#!/usr/bin/env python3
"""交付自测：配额争用 / 到期不断流 / 冷盘读盘失败 / 签收编号与 SHA-256 核对。

直接运行：python3 -I tests/selfcheck.py
容器内：  docker compose run --rm selfcheck
不依赖 pytest，全部用标准库 + Flask test_client；临时目录隔离，结束自动清理。
"""

from __future__ import annotations

import hashlib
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
    INTERRUPTED,
    JobManager,
    MISMATCH,
    OPEN,
    PENDING,
    QUEUED,
    REJECTED,
    SENDING,
    SIGNED,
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

    def get_receipt(self, rid: str):
        return next(r for r in self.manager.snapshot()["receipts"] if r["id"] == rid)

    def new_receipt(self, jid: str) -> dict:
        """发起一次下载，拿到独立签收编号。"""
        resp = self.client.post(f"/jobs/{jid}/receipts")
        assert resp.status_code == 200, resp.status_code
        return resp.get_json()

    def download_receipt(self, jid: str, rid: str, rate: int = 0):
        """凭编号下载正文（test client 会把流式响应完整跑完）。"""
        url = f"/jobs/{jid}/download?receipt={rid}"
        if rate:
            url += f"&rate={rate}"
        return self.client.get(url)

    def cold_digest(self, filename: str) -> str:
        h = hashlib.sha256()
        with open(os.path.join(self.cold, filename), "rb") as fh:
            for block in iter(lambda: fh.read(1024 * 1024), b""):
                h.update(block)
        return h.hexdigest()

    def ack(self, rid: str, size: int, digest: str):
        return self.client.post(
            f"/receipts/{rid}/ack",
            data={"size": str(size), "sha256": digest},
        )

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
        rcpt = h.new_receipt(j1["id"])
        resp = h.download_receipt(j1["id"], rcpt["id"], rate=262144)
        check("OPEN 时下载请求被接受", resp.status_code == 200, f"status={resp.status_code}")

        wait_until("进入 EXPIRING（停接新下载）", 8,
                   lambda: h.get_job(j1["id"])["state"] == EXPIRING)
        blocked = h.client.post(f"/jobs/{j1['id']}/receipts")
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
            rcpt = client.post(f"/jobs/{j1['id']}/receipts").get_json()
            resp = client.get(
                f"/jobs/{j1['id']}/download?rate=131072&receipt={rcpt['id']}"
            )  # 128KiB/s ≈ 8s
            got = sum(len(c) for c in resp.response)
            resp.close()
            results.append((tag, got, rcpt["id"]))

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
        rcpt = h.new_receipt(j1["id"])
        resp = h.download_receipt(j1["id"], rcpt["id"], rate=262144)  # 256KiB/s
        got = sum(len(chunk) for chunk in resp.response)  # 完整读完 1MiB
        resp.close()
        elapsed = time.time() - t0
        # 1MiB / 256KiB/s ≈ 4 秒；注意限速 sleep 在 yield 之后，必须完整消费才计入。
        check("限速下 1MiB 至少耗时约 4 秒", got == 1 * MIB and elapsed >= 3.5,
              f"elapsed={elapsed:.2f}s got={got}")
        wait_until("active_downloads 回落到 0", 5,
                   lambda: h.get_job(j1["id"])["active_downloads"] == 0)
        check("正常结束后在途计数归零", h.get_job(j1["id"])["active_downloads"] == 0)
        check("正文发完编号进入 PENDING（待签收）",
              h.get_receipt(rcpt["id"])["state"] == PENDING,
              f"state={h.get_receipt(rcpt['id'])['state']}")

        # 客户端中途断开：只取第一块就关闭，finally 仍应释放计数、保留副本，
        # 且该编号记为 INTERRUPTED，不能再凭它签收。
        rcpt2 = h.new_receipt(j1["id"])
        resp2 = h.client.get(
            f"/jobs/{j1['id']}/download?receipt={rcpt2['id']}"
        )
        for chunk in resp2.response:
            assert len(chunk) > 0
            break
        resp2.close()
        wait_until("断开后 active_downloads 回落", 5,
                   lambda: h.get_job(j1["id"])["active_downloads"] == 0)
        check("断开后副本仍保留（窗口未到期）",
              any(j1["id"] in n for n in h.hot_files()))
        wait_until("中断编号状态为 INTERRUPTED", 5,
                   lambda: h.get_receipt(rcpt2["id"])["state"] == INTERRUPTED)
        bad = h.get_receipt(rcpt2["id"])
        check("中断编号记录已发字节数且不可签收",
              bad["state"] == INTERRUPTED and 0 < bad["bytes_sent"] < 1 * MIB,
              f"sent={bad['bytes_sent']}")
    finally:
        h.close()


def test_receipt_sign_and_mismatch():
    print("\n=== 场景 5：签收编号、SHA-256 核对、不符与重复提交 ===")
    h = Harness((2,))
    try:
        h.client.post("/quota", data={"quota_bytes": str(4 * MIB)})
        j1 = h.job(0, 300)
        wait_until("工单 OPEN", 10, lambda: h.get_job(j1["id"])["state"] == OPEN)
        digest = h.cold_digest(h.files[0])

        # 非 OPEN 状态不能发起下载（先用一个不存在的工单验证 404 路径）。
        ghost = h.client.post("/jobs/deadbeefdead/receipts")
        check("未知工单发起下载返回 404", ghost.status_code == 404)

        rcpt = h.new_receipt(j1["id"])
        check("新编号初始为 SENDING", h.get_receipt(rcpt["id"])["state"] == SENDING)
        # 还在传就提交核对：拒绝签收且状态不变。
        early = h.ack(rcpt["id"], j1["size"], digest)
        check("传输中提交核对被拒（409，仍 SENDING）",
              early.status_code == 409 and h.get_receipt(rcpt["id"])["state"] == SENDING,
              f"status={early.status_code}")

        resp = h.download_receipt(j1["id"], rcpt["id"])
        body = resp.get_data()
        check("下载正文完整", len(body) == 2 * MIB
              and hashlib.sha256(body).hexdigest() == digest)
        wait_until("编号进入 PENDING", 5,
                   lambda: h.get_receipt(rcpt["id"])["state"] == PENDING)

        # 坏参数：字节数非整数、摘要不是 64 位十六进制 → 400。
        bad_param = h.client.post(f"/receipts/{rcpt['id']}/ack",
                                  data={"size": "abc", "sha256": digest})
        check("字节数非法返回 400", bad_param.status_code == 400)
        bad_hex = h.ack(rcpt["id"], j1["size"], "xyz")
        check("摘要格式非法返回 400", bad_hex.status_code == 400)

        # 字节数不符。
        r1 = h.ack(rcpt["id"], j1["size"] - 1, digest)
        check("字节数不符 → 409 且 MISMATCH",
              r1.status_code == 409 and h.get_receipt(rcpt["id"])["state"] == MISMATCH,
              f"status={r1.status_code}")
        # 摘要不符（字节数对上）。
        r2 = h.ack(rcpt["id"], j1["size"], "00" * 32)
        check("摘要不符 → 409 且仍 MISMATCH",
              r2.status_code == 409 and h.get_receipt(rcpt["id"])["state"] == MISMATCH)
        check("核对次数累加", h.get_receipt(rcpt["id"])["checks"] == 2)

        # 用正确的本地文件核对：签收成功，且记录了服务端正本摘要。
        r3 = h.ack(rcpt["id"], j1["size"], digest)
        check("字节数+摘要相符 → SIGNED",
              r3.status_code == 200 and r3.get_json()["receipt"]["state"] == SIGNED)
        check("编号记录的正本摘要与冷盘一致",
              h.get_receipt(rcpt["id"])["digest"] == digest)
        # 重复提交幂等：仍 SIGNED，返回提示。
        r4 = h.ack(rcpt["id"], j1["size"], digest)
        check("重复签收幂等（409，状态保持 SIGNED）",
              r4.status_code == 409 and h.get_receipt(rcpt["id"])["state"] == SIGNED)
    finally:
        h.close()


def test_concurrent_receipts_independent():
    print("\n=== 场景 6：同一工单并发下载/重试各用独立编号，分别签收 ===")
    import threading

    h = Harness((1,))
    try:
        h.client.post("/quota", data={"quota_bytes": str(2 * MIB)})
        j1 = h.job(0, 300)
        wait_until("工单 OPEN", 10, lambda: h.get_job(j1["id"])["state"] == OPEN)
        digest = h.cold_digest(h.files[0])

        ids = []
        lock = threading.Lock()

        def pull():
            client = h.app.test_client()
            rcpt = client.post(f"/jobs/{j1['id']}/receipts").get_json()
            with lock:
                ids.append(rcpt["id"])
            resp = client.get(f"/jobs/{j1['id']}/download?receipt={rcpt['id']}")
            got = sum(len(c) for c in resp.response)
            resp.close()
            with lock:
                ids.append((rcpt["id"], got))

        threads = [threading.Thread(target=pull) for _ in range(3)]
        for t in threads:
            t.start()
        wait_until("出现并发在途下载", 5,
                   lambda: h.get_job(j1["id"])["active_downloads"] >= 2)
        for t in threads:
            t.join()

        receipt_ids = [x for x in ids if isinstance(x, str)]
        finished = {x[0]: x[1] for x in ids if isinstance(x, tuple)}
        check("三次下载拿到三个互不相同的签收编号",
              len(set(receipt_ids)) == 3, f"ids={receipt_ids}")
        check("三路均完整收到 1MiB",
              sorted(finished.values()) == [1 * MIB] * 3, f"got={finished}")
        wait_until("三个编号全部 PENDING", 5, lambda: all(
            h.get_receipt(rid)["state"] == PENDING for rid in receipt_ids))

        # 同一编号不能重复开始第二次下载（重试必须重新取号）。
        reuse = h.client.get(
            f"/jobs/{j1['id']}/download?receipt={receipt_ids[0]}"
        )
        check("编号不可复用，重试需新编号（404）", reuse.status_code == 404,
              f"status={reuse.status_code}")

        # 两个编号正常签收，第三个故意拿错文件核对成 MISMATCH，再补正确核对。
        for rid in receipt_ids[:2]:
            ok = h.ack(rid, 1 * MIB, digest)
            check(f"编号 {rid[:8]} 签收成功", ok.status_code == 200
                  and h.get_receipt(rid)["state"] == SIGNED)
        wrong = h.ack(receipt_ids[2], 1 * MIB, "11" * 32)
        check("第三路错文件 → MISMATCH",
              wrong.status_code == 409
              and h.get_receipt(receipt_ids[2])["state"] == MISMATCH)
        fixed = h.ack(receipt_ids[2], 1 * MIB, digest)
        check("重新选正确文件后补签收成功",
              fixed.status_code == 200
              and h.get_receipt(receipt_ids[2])["state"] == SIGNED)
        check("三个编号最终全部 SIGNED",
              all(h.get_receipt(r)["state"] == SIGNED for r in receipt_ids))
    finally:
        h.close()


def test_interrupted_receipt_cannot_sign():
    print("\n=== 场景 7：传输中断的编号不可签收，重试取新编号可正常签收 ===")
    h = Harness((1,))
    try:
        h.client.post("/quota", data={"quota_bytes": str(2 * MIB)})
        j1 = h.job(0, 300)
        wait_until("工单 OPEN", 10, lambda: h.get_job(j1["id"])["state"] == OPEN)
        digest = h.cold_digest(h.files[0])

        # 限速 64KiB/s，完整下载约 16 秒；只消费一块就断开，必然不完整。
        rcpt = h.new_receipt(j1["id"])
        resp = h.client.get(
            f"/jobs/{j1['id']}/download?rate=65536&receipt={rcpt['id']}"
        )
        for chunk in resp.response:
            assert len(chunk) > 0
            break
        resp.close()
        wait_until("中断编号落为 INTERRUPTED", 5,
                   lambda: h.get_receipt(rcpt["id"])["state"] == INTERRUPTED)
        rec = h.get_receipt(rcpt["id"])
        check("记录的已发字节少于正本", 0 < rec["bytes_sent"] < 1 * MIB,
              f"sent={rec['bytes_sent']}")
        # 即使提交了“恰好正确”的字节数和摘要，服务端也不认（正文没发完）。
        r = h.ack(rcpt["id"], 1 * MIB, digest)
        check("中断编号拒绝签收（409，保持 INTERRUPTED）",
              r.status_code == 409 and rec["state"] == INTERRUPTED)

        # 重试：新发起一次下载，拿到新编号并完整传输、签收。
        rcpt2 = h.new_receipt(j1["id"])
        check("重试得到不同的新编号", rcpt2["id"] != rcpt["id"])
        resp2 = h.download_receipt(j1["id"], rcpt2["id"])
        check("重试下载正文完整",
              resp2.get_data() and len(resp2.get_data()) == 1 * MIB)
        wait_until("新编号 PENDING", 5,
                   lambda: h.get_receipt(rcpt2["id"])["state"] == PENDING)
        ok = h.ack(rcpt2["id"], 1 * MIB, digest)
        check("重试编号签收成功",
              ok.status_code == 200
              and h.get_receipt(rcpt2["id"])["state"] == SIGNED)
    finally:
        h.close()


def test_sign_after_hot_reclaim():
    print("\n=== 场景 8：热盘副本按原规则回收后，仍能凭编号签收本班次下载 ===")
    h = Harness((1,))
    try:
        h.client.post("/quota", data={"quota_bytes": str(2 * MIB)})
        j1 = h.job(0, 2)  # 2 秒开放窗口
        wait_until("工单 OPEN", 10, lambda: h.get_job(j1["id"])["state"] == OPEN)
        digest = h.cold_digest(h.files[0])

        rcpt = h.new_receipt(j1["id"])
        resp = h.download_receipt(j1["id"], rcpt["id"])
        body = resp.get_data()
        check("正文完整收到", len(body) == 1 * MIB
              and hashlib.sha256(body).hexdigest() == digest)
        wait_until("编号 PENDING", 5,
                   lambda: h.get_receipt(rcpt["id"])["state"] == PENDING)

        # 按原规则：到期 EXPIRING → 在途归零 → 删副本、释放配额、DONE。
        wait_until("工单到期并被收割为 DONE", 12,
                   lambda: h.get_job(j1["id"])["state"] == DONE)
        check("热盘副本已删除、预留归零",
              h.hot_files() == [] and h.manager.reserved == 0,
              f"hot={h.hot_files()} reserved={h.manager.reserved}")
        check("收割后编号记录仍保留且为 PENDING",
              h.get_receipt(rcpt["id"])["state"] == PENDING)

        # 回收后才核对签收：服务端用内存中的正本字节数/摘要核对，不依赖热盘文件。
        ok = h.ack(rcpt["id"], 1 * MIB, digest)
        check("回收后凭编号签收成功（SIGNED）",
              ok.status_code == 200
              and h.get_receipt(rcpt["id"])["state"] == SIGNED,
              f"status={ok.status_code}")

        # 收割后的工单不能再发起新下载。
        ghost = h.client.post(f"/jobs/{j1['id']}/receipts")
        check("DONE 工单不再发新编号（404）", ghost.status_code == 404)
    finally:
        h.close()


def test_legacy_download_link_auto_receipt():
    print("\n=== 场景 9：不带编号的直连下载自动补编号，仍可完整签收 ===")
    h = Harness((1,))
    try:
        h.client.post("/quota", data={"quota_bytes": str(2 * MIB)})
        j1 = h.job(0, 300)
        wait_until("工单 OPEN", 10, lambda: h.get_job(j1["id"])["state"] == OPEN)
        digest = h.cold_digest(h.files[0])

        resp = h.client.get(f"/jobs/{j1['id']}/download")  # 无 receipt 参数
        check("直连下载 200 且响应头补发编号",
              resp.status_code == 200 and bool(resp.headers.get("X-Receipt-Id")),
              f"status={resp.status_code}")
        rid = resp.headers["X-Receipt-Id"]
        body = resp.get_data()
        check("直连下载正文完整", len(body) == 1 * MIB
              and hashlib.sha256(body).hexdigest() == digest)
        wait_until("自动编号进入 PENDING", 5,
                   lambda: h.get_receipt(rid)["state"] == PENDING)
        ok = h.ack(rid, 1 * MIB, digest)
        check("自动补发的编号同样可签收",
              ok.status_code == 200 and h.get_receipt(rid)["state"] == SIGNED)
    finally:
        h.close()


def test_receipt_expired_before_download():
    print("\n=== 场景 10：取号后窗口到期才下载 → 编号中断、不可签收 ===")
    h = Harness((1,))
    try:
        h.client.post("/quota", data={"quota_bytes": str(2 * MIB)})
        j1 = h.job(0, 1)  # 1 秒开放窗口
        wait_until("工单 OPEN", 10, lambda: h.get_job(j1["id"])["state"] == OPEN)
        rcpt = h.new_receipt(j1["id"])
        check("取号成功且为 SENDING", h.get_receipt(rcpt["id"])["state"] == SENDING)
        # 故意不下载，等窗口到期并被收割。
        wait_until("工单收割 DONE", 12,
                   lambda: h.get_job(j1["id"])["state"] == DONE)
        resp = h.client.get(f"/jobs/{j1['id']}/download?receipt={rcpt['id']}")
        check("到期后凭旧号下载被拒（404）", resp.status_code == 404,
              f"status={resp.status_code}")
        rec = h.get_receipt(rcpt["id"])
        check("旧号落为 INTERRUPTED 且已发 0 字节",
              rec["state"] == INTERRUPTED and rec["bytes_sent"] == 0,
              f"state={rec['state']} sent={rec['bytes_sent']}")
        digest = h.cold_digest(h.files[0])
        r = h.ack(rcpt["id"], 1 * MIB, digest)
        check("该编号不可签收", r.status_code == 409
              and h.get_receipt(rcpt["id"])["state"] == INTERRUPTED)
        check("在途计数没有泄漏", h.get_job(j1["id"])["active_downloads"] == 0)
    finally:
        h.close()


def main() -> int:
    test_oversize_rejected()
    test_quota_contention()
    test_expiry_keeps_streams()
    test_expiry_waits_for_all_streams()
    test_cold_read_failure()
    test_rate_limit_and_disconnect()
    test_receipt_sign_and_mismatch()
    test_concurrent_receipts_independent()
    test_interrupted_receipt_cannot_sign()
    test_sign_after_hot_reclaim()
    test_legacy_download_link_auto_receipt()
    test_receipt_expired_before_download()

    print("\n================ 自测汇总 ================")
    failed = [n for n, ok, _ in RESULTS if not ok]
    for name, ok, detail in RESULTS:
        print(f"[{'PASS' if ok else 'FAIL'}] {name} {detail}")
    print(f"\n共 {len(RESULTS)} 项，失败 {len(failed)} 项")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
