"""Flask 应用工厂：签收编号、限速流式下载与 SHA-256 核对。"""

from __future__ import annotations

import os
import re
import time

from flask import Flask, abort, jsonify, redirect, render_template, request, url_for
from werkzeug.utils import safe_join

from .manager import JobManager

HEX64 = re.compile(r"^[0-9a-fA-F]{64}$")


def create_app(manager: JobManager | None = None) -> Flask:
    app = Flask(__name__)
    app.secret_key = os.environ.get("SECRET_KEY", "forensic-station-dev-key")

    if manager is None:
        manager = JobManager(
            cold_dir=os.environ.get("COLD_DIR", "/cold"),
            hot_dir=os.environ.get("HOT_DIR", "/hot"),
        )
        manager.start()
    app.manager = manager

    # ---------------------------------------------------------------- 页面

    @app.get("/")
    def index():
        return render_template("index.html", snap=manager.snapshot())

    @app.post("/quota")
    def update_quota():
        raw = request.form.get("quota_bytes", "").strip()
        try:
            quota = int(raw)
            if quota < 0:
                raise ValueError
        except ValueError:
            abort(400, "配额必须是非负整数（字节）")
        manager.set_quota(quota)
        return redirect(url_for("index"))

    @app.post("/jobs")
    def create_job():
        filename = request.form.get("filename", "")
        duration = request.form.get("duration", "").strip()
        fault = request.form.get("fault") == "on"
        try:
            duration = int(duration)
        except ValueError:
            abort(400, "开放时长必须是整数秒")
        job, error = manager.submit(filename, duration, fault)
        if error:
            # REJECTED 也保留工单记录，页面上能看到退回原因。
            return render_template(
                "index.html",
                snap=manager.snapshot(),
                flash_error=error,
                last_job_id=job["id"] if job else None,
            ), 409
        return redirect(url_for("index", created=job["id"]))

    @app.get("/api/status")
    def api_status():
        return jsonify(manager.snapshot())

    # ------------------------------------------------ 下载与签收（编号驱动）

    @app.post("/jobs/<job_id>/receipts")
    def create_receipt(job_id: str):
        """每发起一次下载就分配一个独立签收编号（并发/重试各不相同）。"""
        receipt, error = manager.create_receipt(job_id)
        if error:
            abort(404, error)
        return jsonify(receipt)

    @app.post("/receipts/<receipt_id>/ack")
    def acknowledge_receipt(receipt_id: str):
        """接收方只提交本地文件的字节数与 SHA-256，由服务端与正本核对。"""
        raw_size = (request.form.get("size") or "").strip()
        digest = (request.form.get("sha256") or "").strip().lower()
        try:
            size = int(raw_size)
            if size < 0:
                raise ValueError
        except ValueError:
            abort(400, "字节数必须是非负整数")
        if not HEX64.match(digest):
            abort(400, "SHA-256 必须是 64 位十六进制字符串")
        receipt, error = manager.acknowledge(receipt_id, size, digest)
        if receipt is None:
            abort(404, error)
        status = 200 if error is None else 409
        return jsonify({"receipt": receipt, "error": error}), status

    @app.get("/jobs/<job_id>/download")
    def download(job_id: str):
        # 限速：默认 0 表示不限；页面可指定字节/秒。
        rate_raw = request.args.get("rate", "0")
        try:
            rate = max(0, int(rate_raw))
        except ValueError:
            rate = 0

        receipt_id = request.args.get("receipt", "").strip()
        if receipt_id:
            # 标准路径：先取签收编号，再凭编号下载正文。
            job, receipt, error = manager.acquire_download(receipt_id)
            if error:
                abort(404, error)
        else:
            # 兼容直接链接：现场补一个编号，保证每次下载仍有独立编号可签收。
            receipt, error = manager.create_receipt(job_id)
            if error:
                abort(404, error)
            receipt_id = receipt["id"]
            job, receipt, error = manager.acquire_download(receipt_id)
            if error:
                abort(404, error)

        hot_path = safe_join(manager.hot_dir, os.path.basename(job["hot_path"]))
        if not hot_path or not os.path.isfile(hot_path):
            # 副本意外缺失：释放占用并把该次下载记为中断，页面给出对应状态。
            manager.finish_download(receipt_id, 0)
            abort(404, "副本文件缺失，本次下载记为中断")

        chunk_size = 256 * 1024  # 256 KiB/块，限速更平滑

        def stream():
            sent = 0
            try:
                with open(hot_path, "rb") as fh:
                    while True:
                        chunk = fh.read(chunk_size)
                        if not chunk:
                            break
                        # 先计数再交出：客户端在 yield 期间断开时，这块已交给
                        # WSGI 层，finally 里 sent 不会丢；是否真到达由接收方
                        # 签收时的字节数/SHA-256 复核兜底，截断文件不可能签过。
                        sent += len(chunk)
                        yield chunk
                        if rate > 0:
                            time.sleep(len(chunk) / rate)
            finally:
                # 正常读完或客户端断开都会执行：结算编号状态并释放在途计数，
                # 收割线程据此释放/删除副本。
                manager.finish_download(receipt_id, sent)

        response = app.response_class(stream(), mimetype="application/octet-stream")
        response.headers.set(
            "Content-Disposition",
            f'attachment; filename="{job["filename"]}"',
        )
        response.headers["Content-Length"] = str(job["size"])
        response.headers["X-Job-Id"] = job_id
        response.headers["X-Receipt-Id"] = receipt_id
        return response

    return app
