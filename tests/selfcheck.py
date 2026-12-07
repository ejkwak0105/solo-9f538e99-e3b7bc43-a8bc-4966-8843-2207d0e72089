#!/usr/bin/env python3
"""交付自测：配额争用 / 到期不断流 / 冷盘读盘失败。

直接运行：python3 -I tests/selfcheck.py
容器内：  docker compose run --rm selfcheck
不依赖 pytest，全部用标准库 + Flask test_client；临时目录隔离，结束自动清理。
"""

from __future__ import annotations

import os
import shutil
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app import create_app  # noqa: E402
from app.manager import (  # noqa: E402
    COPYING,
    DONE,
    EXPIRING,
    FAILED,
    JobManager,
    OPEN,
    QUEUED,
    REJECTED,
)
from scripts.seed_cold import main as seed_main  # noqa: E402

MIB = 1024 * 1024
RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    RESULTS.append((name, bool(cond), detail))
    print(f"[{'PASS' if cond else 'FAIL'}] {name} {detail}")


def wait_until(desc: str, timeout: float, predicate):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(0.1)
    raise AssertionError(f"等待超时：{desc}（末次结果={last!r}）")


class Harness:
    def __init__(self, sizes_mib: tuple[int, ...]):
        self.root = tempfile.mkdtemp(prefix="forensic-selfcheck-")
        self.cold = os.path.join(self.root, "cold")
        self.hot = os.path.join(self.root, "hot")
        os.makedirs(self.cold, exist_ok=True)
        seed_main([self.cold, *map(str, sizes_mib)])
        self.manager = JobManager(self.cold, self.hot)
        self.manager.start()
        self.app = create_app(self.manager)
        self.client = self.app.test_client()
        self.files = sorted(os.listdir(self.cold))

    def job(self, idx: int, duration: int, fault: bool = False):
        resp = self.client.post(
            "/jobs",
            data={
                "filename": self.files[idx],
                "duration": str(duration),
                **({"fault": "on"} if fault else {}),
            },
        )
        assert resp.status_code in (302, 409), resp.status_code
        snap = self.manager.snapshot()
        return snap["jobs"][-1]

    def get_job(self, jid: str):
        return next(j for j in self.manager.snapshot()["jobs"] if j["id"] == jid)

    def hot_files(self):
        return sorted(os.listdir(self.hot))

    def close(self):
        self.manager.shutdown()
        shutil.rmtree(self.root, ignore_errors=True)


def test_oversize_rejected():
    print("\n=== 场景 0：单份超额直接退回 ===")
    h = Harness((2,))
    try:
        h.client.post("/quota", data={"quota_bytes": str(1 * MIB)})
        job = h.job(0, 60)  # 2 MiB 文件 > 1 MiB 配额
        check("超额工单状态为 REJECTED", job["state"] == REJECTED, f"state={job['state']}")
        check("REJECTED 不占预留", h.manager.reserved == 0, f"reserved={h.manager.reserved}")
        check("热盘没有任何副本/残片", h.hot_files() == [], f"hot={h.hot_files()}")
        # 配额调大后同一份文件可正常受理
        h.client.post("/quota", data={"quota_bytes": str(4 * MIB)})
        job2 = h.job(0, 60)
        wait_until("第二单 OPEN", 10, lambda: h.get_job(job2["id"])["state"] == OPEN)
        check("配额足够后正常开放", h.get_job(job2["id"])["state"] == OPEN)
    finally:
        h.close()


def test_quota_contention():
    print("\n=== 场景 1：配额争用（整份预留 / 排队 / 释放后续放 / 残片为零）===")
    h = Harness((2, 2, 2))
    try:
        h.client.post("/quota", data={"quota_bytes": str(5 * MIB)})
        j1 = h.job(0, 300)
        j2 = h.job(1, 300)
        j3 = h.job(2, 300)
        wait_until("j1 OPEN", 10, lambda: h.get_job(j1["id"])["state"] == OPEN)
        wait_until("j2 OPEN", 10, lambda: h.get_job(j2["id"])["state"] == OPEN)
        s = h.manager.snapshot()
        check("两份占满 4MiB 预留", s["reserved"] == 4 * MIB, f"reserved={s['reserved']}")
        check("第三单按 FIFO 排队", h.get_job(j3["id"])["state"] == QUEUED)
        check("热盘实占=逻辑预留（无残片）",
              s["hot_actual_used"] == s["reserved"] == 4 * MIB,
              f"actual={s['hot_actual_used']}")

        # 模拟 j1 到期收割：置 EXPIRING 后由收割线程删除副本、释放配额。
        j1_obj = h.manager.jobs[j1["id"]]
        with h.manager.lock:
            j1_obj["state"] = EXPIRING
        wait_until("j1 被收割为 DONE", 5,
                   lambda: h.get_job(j1["id"])["state"] == DONE)
        check("j1 副本已删除",
              all(j1["id"] not in name for name in h.hot_files()),
              f"hot={h.hot_files()}")
        wait_until("j3 获得预留并 OPEN", 10,
                   lambda: h.get_job(j3["id"])["state"] == OPEN)
        s = h.manager.snapshot()
        check("j3 开放后预留回到 4MiB", s["reserved"] == 4 * MIB, f"reserved={s['reserved']}")
        check("等待时长已记录", h.get_job(j3["id"])["wait_seconds"] is not None,
              f"wait={h.get_job(j3['id'])['wait_seconds']}")
    finally:
        h.close()


def test_expiry_keeps_streams():
    print("\n=== 场景 2：到期不断流（停接新下载，在途结束后才删副本）===")
    h = Harness((2,))
    try:
        h.client.post("/quota", data={"quota_bytes": str(4 * MIB)})
        j1 = h.job(0, 2)  # 2 秒开放窗口
        wait_until("工单 OPEN", 10, lambda: h.get_job(j1["id"])["state"] == OPEN)

        # 限速 256KiB/s：2MiB 约需 8 秒，必然跨过到期点。
        resp = h.client.get(f"/jobs/{j1['id']}/download?rate=262144")
        check("OPEN 时下载请求被接受", resp.status_code == 200, f"status={resp.status_code}")

        wait_until("进入 EXPIRING（停接新下载）", 8,
                   lambda: h.get_job(j1["id"])["state"] == EXPIRING)
        blocked = h.client.get(f"/jobs/{j1['id']}/download")
        check("EXPIRING 后新下载被拒（404）", blocked.status_code == 404,
              f"status={blocked.status_code}")
        check("在途计数=1，副本仍在",
              h.get_job(j1["id"])["active_downloads"] == 1
              and any(j1["id"] in n for n in h.hot_files()))

        received = 0
        for chunk in resp.iter_redirected_chunks() if hasattr(resp, "iter_redirected_chunks") \
                else resp.response:
            received += len(chunk)
        check("在途传输完整读完，未被到期打断", received == 2 * MIB,
              f"received={received}")
        wait_until("传输结束后收割为 DONE", 5,
                   lambda: h.get_job(j1["id"])["state"] == DONE)
        check("副本删除、配额归零",
              h.hot_files() == [] and h.manager.reserved == 0,
              f"hot={h.hot_files()} reserved={h.manager.reserved}")
        check("在途计数已回落", h.get_job(j1["id"])["active_downloads"] == 0)
    finally:
        h.close()


def test_expiry_waits_for_all_streams():
    print("\n=== 场景 2b：多个在途下载全部结束才收割 ===")
    import threading

    h = Harness((1,))
    try:
        h.client.post("/quota", data={"quota_bytes": str(2 * MIB)})
        j1 = h.job(0, 2)
        wait_until("工单 OPEN", 10, lambda: h.get_job(j1["id"])["state"] == OPEN)

        results = []

        def pull(tag: str):
            client = h.app.test_client()
            resp = client.get(f"/jobs/{j1['id']}/download?rate=131072")  # 128KiB/s ≈ 8s
            got = sum(len(c) for c in resp.response)
            resp.close()
            results.append((tag, got))

        t1 = threading.Thread(target=pull, args=("a",))
        t2 = threading.Thread(target=pull, args=("b",))
        t1.start(); t2.start()
        wait_until("两个在途下载计数=2", 5,
                   lambda: h.get_job(j1["id"])["active_downloads"] == 2)
        wait_until("进入 EXPIRING", 8,
                   lambda: h.get_job(j1["id"])["state"] == EXPIRING)
        check("EXPIRING 期间副本保留、在途=2",
              h.get_job(j1["id"])["active_downloads"] == 2
              and any(j1["id"] in n for n in h.hot_files()))
        t1.join(); t2.join()
        check("两路均完整收到 1MiB", sorted(r[1] for r in results) == [1 * MIB, 1 * MIB],
              f"results={results}")
        wait_until("全部结束后收割 DONE", 5,
                   lambda: h.get_job(j1["id"])["state"] == DONE)
        check("副本删除、预留归零",
              h.hot_files() == [] and h.manager.reserved == 0)
    finally:
        h.close()


def test_cold_read_failure():
    print("\n=== 场景 3：冷盘读到一半报错（残片删除，排队单继续）===")
    h = Harness((2, 2))
    try:
        h.client.post("/quota", data={"quota_bytes": str(3 * MIB)})
        bad = h.job(0, 300, fault=True)
        good = h.job(1, 300)
        wait_until("故障单进入 COPYING", 8,
                   lambda: h.get_job(bad["id"])["state"] in (FAILED, COPYING))
        wait_until("故障单 FAILED", 10,
                   lambda: h.get_job(bad["id"])["state"] == FAILED)
        bad_job = h.get_job(bad["id"])
        check("失败原因已记录", "模拟冷盘" in (bad_job["error"] or ""), f"err={bad_job['error']}")
        check(".part 残片已删除",
              all(not n.endswith(".part") for n in h.hot_files()),
              f"hot={h.hot_files()}")
        # 故障单自身已释放预留；此时排队单可能已顶上占用，故按单核对而非看总量。
        check("失败单不再计入预留（状态为 FAILED）",
              bad_job["state"] == FAILED and bad_job["reserved_at"] is not None)
        wait_until("排队单继续执行并 OPEN", 10,
                   lambda: h.get_job(good["id"])["state"] == OPEN)
        good_job = h.get_job(good["id"])
        check("排队单拿到完整副本",
              any(good["id"] in n for n in h.hot_files())
              and good_job["size"] == 2 * MIB)
        check("排队单重新占满预留", h.manager.reserved == 2 * MIB,
              f"reserved={h.manager.reserved}")
    finally:
        h.close()


def test_rate_limit_and_disconnect():
    print("\n=== 场景 4：限速生效与客户端断开释放计数 ===")
    h = Harness((1,))
    try:
        h.client.post("/quota", data={"quota_bytes": str(2 * MIB)})
        j1 = h.job(0, 300)
        wait_until("工单 OPEN", 10, lambda: h.get_job(j1["id"])["state"] == OPEN)

        t0 = time.time()
        resp = h.client.get(f"/jobs/{j1['id']}/download?rate=262144")  # 256KiB/s
        got = sum(len(chunk) for chunk in resp.response)  # 完整读完 1MiB
        resp.close()
        elapsed = time.time() - t0
        # 1MiB / 256KiB/s ≈ 4 秒；注意限速 sleep 在 yield 之后，必须完整消费才计入。
        check("限速下 1MiB 至少耗时约 4 秒", got == 1 * MIB and elapsed >= 3.5,
              f"elapsed={elapsed:.2f}s got={got}")
        wait_until("active_downloads 回落到 0", 5,
                   lambda: h.get_job(j1["id"])["active_downloads"] == 0)
        check("正常结束后在途计数归零", h.get_job(j1["id"])["active_downloads"] == 0)

        # 客户端中途断开：只取第一块就关闭，finally 仍应释放计数、保留副本。
        resp2 = h.client.get(f"/jobs/{j1['id']}/download")
        for chunk in resp2.response:
            assert len(chunk) > 0
            break
        resp2.close()
        wait_until("断开后 active_downloads 回落", 5,
                   lambda: h.get_job(j1["id"])["active_downloads"] == 0)
        check("断开后副本仍保留（窗口未到期）",
              any(j1["id"] in n for n in h.hot_files()))
    finally:
        h.close()


def main() -> int:
    test_oversize_rejected()
    test_quota_contention()
    test_expiry_keeps_streams()
    test_expiry_waits_for_all_streams()
    test_cold_read_failure()
    test_rate_limit_and_disconnect()

    print("\n================ 自测汇总 ================")
    failed = [n for n, ok, _ in RESULTS if not ok]
    for name, ok, detail in RESULTS:
        print(f"[{'PASS' if ok else 'FAIL'}] {name} {detail}")
    print(f"\n共 {len(RESULTS)} 项，失败 {len(failed)} 项")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
