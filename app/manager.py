"""取证下载工单管理器。

职责：
- 维护热盘配额与按整份录像的空间预留；
- 单份超过总配额的工单直接退回（REJECTED），暂时放不下的排队（QUEUED）；
- 严格 FIFO 从只读冷盘复制，副本完整落盘后才置为 OPEN 并开始计时；
- 到期后停止接新下载（EXPIRING），等在途传输全部结束才删除副本、释放配额；
- 冷盘读取失败时删除残片、释放预留，让后续排队单继续。

所有共享状态均在 self.lock 下访问，复制/收割由守护线程驱动。
"""

from __future__ import annotations

import logging
import os
import threading
import time
import uuid

log = logging.getLogger("forensic")

QUEUED = "QUEUED"        # 已受理，等待预留空间
REJECTED = "REJECTED"    # 单份超过整个热盘配额，直接退回
COPYING = "COPYING"      # 已预留空间，正在从冷盘复制
OPEN = "OPEN"            # 副本完整，可下载，开放计时中
EXPIRING = "EXPIRING"    # 已到期，不接新下载，等待在途传输结束
DONE = "DONE"            # 副本已删除，配额已释放
FAILED = "FAILED"        # 冷盘读取失败，残片已删除，配额已释放

ACTIVE_STATES = (QUEUED, COPYING, OPEN, EXPIRING)
COPY_CHUNK = 1024 * 1024  # 1 MiB
TMP_SUFFIX = ".part"


class JobManager:
    def __init__(self, cold_dir: str, hot_dir: str):
        self.cold_dir = cold_dir
        self.hot_dir = hot_dir
        os.makedirs(self.hot_dir, exist_ok=True)

        self.quota = 0
        self.reserved = 0
        self.jobs: dict[str, dict] = {}
        self.order: list[str] = []
        self.files: dict[str, int] = {}

        self.lock = threading.RLock()
        self.cond = threading.Condition(self.lock)
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []

        self.scan_cold()
        # 配额状态只存在于内存，启动时清掉上次运行遗留的热盘副本。
        self._clean_hot()

    # ------------------------------------------------------------------ 启动

    def start(self) -> None:
        if self._threads:
            return
        t1 = threading.Thread(target=self._scheduler_loop, name="copy-scheduler", daemon=True)
        t2 = threading.Thread(target=self._reaper_loop, name="reaper", daemon=True)
        t1.start()
        t2.start()
        self._threads = [t1, t2]

    def shutdown(self) -> None:
        self._stop.set()
        with self.cond:
            self.cond.notify_all()
        for t in self._threads:
            t1 = t
            t1.join(timeout=5)

    # ------------------------------------------------------------- 冷盘扫描

    def scan_cold(self) -> dict[str, int]:
        files: dict[str, int] = {}
        if os.path.isdir(self.cold_dir):
            for name in sorted(os.listdir(self.cold_dir)):
                path = os.path.join(self.cold_dir, name)
                if os.path.isfile(path):
                    files[name] = os.path.getsize(path)
        with self.lock:
            self.files = files
        return files

    def _clean_hot(self) -> None:
        try:
            for name in os.listdir(self.hot_dir):
                try:
                    os.remove(os.path.join(self.hot_dir, name))
                except OSError:
                    pass
        except OSError:
            pass
        with self.lock:
            self.reserved = 0

    # ------------------------------------------------------------------ 配额

    def set_quota(self, quota_bytes: int) -> int:
        with self.lock:
            self.quota = max(0, int(quota_bytes))
            self.cond.notify_all()
            return self.quota

    def list_cold_files(self) -> list[dict]:
        with self.lock:
            return [{"name": name, "size": size} for name, size in self.files.items()]

    # -------------------------------------------------------------- 工单受理

    def submit(self, filename: str, duration: int, fault: bool = False):
        """受理一单。返回 (job, error)；error 非空表示被退回。"""
        with self.lock:
            size = self.files.get(filename)
            if size is None:
                return None, "冷盘中不存在该录像文件"
            duration = int(duration)
            if duration <= 0:
                return None, "开放时长必须为大于 0 的秒数"

            job = self._new_job_locked(filename, size, duration, bool(fault))

            # 单份录像比整个热盘配额还大：直接退回，不进队列。
            if size > self.quota:
                job["state"] = REJECTED
                job["finished_at"] = time.time()
                job["error"] = (
                    f"单份 {size} 字节 > 热盘配额 {self.quota} 字节，直接退回"
                )
                self.cond.notify_all()
                return job, job["error"]

            job["state"] = QUEUED
            self.cond.notify_all()
            return job, None

    def _new_job_locked(self, filename, size, duration, fault) -> dict:
        job = {
            "id": uuid.uuid4().hex[:12],
            "filename": filename,
            "size": size,
            "duration": duration,
            "fault": fault,
            "state": QUEUED,
            "created_at": time.time(),
            "reserved_at": None,
            "opened_at": None,
            "expires_at": None,
            "finished_at": None,
            "wait_seconds": None,
            "active_downloads": 0,
            "hot_path": None,
            "error": None,
        }
        self.jobs[job["id"]] = job
        self.order.append(job["id"])
        return job

    # ------------------------------------------------------- 复制调度（FIFO）

    def _head_queued_locked(self):
        for jid in self.order:
            job = self.jobs[jid]
            if job["state"] == QUEUED:
                return job
        return None

    def _scheduler_loop(self) -> None:
        while not self._stop.is_set():
            with self.cond:
                job = None
                while not self._stop.is_set():
                    head = self._head_queued_locked()
                    if head is None:
                        self.cond.wait(timeout=1.0)
                        continue
                    # 严格 FIFO：队首放不下就等，不跳过它去放后面的单。
                    if head["size"] <= self.quota - self.reserved:
                        head["state"] = COPYING
                        head["reserved_at"] = time.time()
                        self.reserved += head["size"]
                        job = head
                        break
                    self.cond.wait(timeout=1.0)
            if self._stop.is_set():
                return
            if job is not None:
                self._copy_job(job)

    def _copy_job(self, job: dict) -> None:
        src = os.path.join(self.cold_dir, job["filename"])
        final = os.path.join(self.hot_dir, f"{job['id']}_{job['filename']}")
        tmp = final + TMP_SUFFIX
        copied = 0
        try:
            with open(src, "rb") as fsrc, open(tmp, "wb") as fdst:
                while True:
                    if self._stop.is_set():
                        raise OSError("服务正在停止，复制中断")
                    chunk = fsrc.read(COPY_CHUNK)
                    if not chunk:
                        break
                    fdst.write(chunk)
                    copied += len(chunk)
                    # 模拟冷盘读到一半报错：复制过半后注入一次读取失败。
                    if job["fault"] and job["size"] > 0 and copied * 2 >= job["size"]:
                        raise OSError("模拟冷盘读取中断（fault injection 触发）")
                fdst.flush()
                os.fsync(fdst.fileno())
            # 写全之后原子改名，OPEN 状态下文件必然完整。
            os.replace(tmp, final)
            with self.lock:
                now = time.time()
                job["hot_path"] = final
                job["state"] = OPEN
                job["opened_at"] = now
                job["expires_at"] = now + job["duration"]
                job["wait_seconds"] = round(now - job["created_at"], 3)
                self.cond.notify_all()
            log.info("job %s 复制完成，开放至 %s", job["id"], job["expires_at"])
        except OSError as exc:
            # 删掉残片（临时文件与可能的目标文件），释放预留，队列继续。
            for path in (tmp, final):
                try:
                    os.remove(path)
                except OSError:
                    pass
            with self.lock:
                job["state"] = FAILED
                job["error"] = str(exc)
                job["finished_at"] = time.time()
                self.reserved -= job["size"]
                self.cond.notify_all()
            log.warning("job %s 冷盘读取失败：%s", job["id"], exc)

    # ------------------------------------------------------------- 到期收割

    def _reaper_loop(self) -> None:
        while not self._stop.is_set():
            to_finish: list[dict] = []
            with self.lock:
                now = time.time()
                for jid in self.order:
                    job = self.jobs[jid]
                    if job["state"] == OPEN and now >= job["expires_at"]:
                        # 到期：先停接新下载（acquire 只认 OPEN）。
                        job["state"] = EXPIRING
                    elif job["state"] == EXPIRING and job["active_downloads"] == 0:
                        to_finish.append(job)
            for job in to_finish:
                self._finish_job(job)
            self._stop.wait(0.5)

    def _finish_job(self, job: dict) -> None:
        try:
            if job["hot_path"]:
                os.remove(job["hot_path"])
        except OSError:
            pass
        with self.lock:
            if job["state"] != EXPIRING:
                return
            job["state"] = DONE
            job["finished_at"] = time.time()
            self.reserved -= job["size"]
            self.cond.notify_all()
        log.info("job %s 已收割，副本删除并释放配额", job["id"])

    # ------------------------------------------------------------- 下载计数

    def acquire_download(self, job_id: str):
        """只有 OPEN 状态能接新下载；EXPIRING/其他状态一律拒绝。"""
        with self.lock:
            job = self.jobs.get(job_id)
            if job is not None and job["state"] == OPEN:
                job["active_downloads"] += 1
                return dict(job)
            return None

    def release_download(self, job_id: str) -> None:
        with self.lock:
            job = self.jobs.get(job_id)
            if job is not None:
                job["active_downloads"] = max(0, job["active_downloads"] - 1)
                self.cond.notify_all()

    # ----------------------------------------------------------------- 快照

    def hot_usage(self) -> int:
        with self.lock:
            return self._hot_usage_locked()

    def _hot_usage_locked(self) -> int:
        total = 0
        try:
            for name in os.listdir(self.hot_dir):
                path = os.path.join(self.hot_dir, name)
                if os.path.isfile(path):
                    total += os.path.getsize(path)
        except OSError:
            pass
        return total

    def snapshot(self) -> dict:
        now = time.time()
        with self.lock:
            jobs = []
            for jid in self.order:
                job = self.jobs[jid]
                data = dict(job)
                if job["state"] == OPEN:
                    data["remaining_seconds"] = max(0.0, round(job["expires_at"] - now, 1))
                if job["state"] in (QUEUED, COPYING) and job["wait_seconds"] is None:
                    data["waited_so_far"] = round(now - job["created_at"], 1)
                jobs.append(data)
            return {
                "now": now,
                "quota": self.quota,
                "reserved": self.reserved,
                "remaining": self.quota - self.reserved,
                "hot_actual_used": self._hot_usage_locked(),
                "files": [{"name": n, "size": s} for n, s in self.files.items()],
                "jobs": jobs,
            }
