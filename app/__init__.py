"""Flask 应用工厂与限速流式下载。"""

from __future__ import annotations

import os
import time

from flask import Flask, abort, jsonify, redirect, render_template, request, url_for
from werkzeug.utils import safe_join

from .manager import JobManager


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

    # ---------------------------------------------------------------- 下载

    @app.get("/jobs/<job_id>/download")
    def download(job_id: str):
        # 限速：默认 0 表示不限；页面可指定字节/秒。
        rate_raw = request.args.get("rate", "0")
        try:
            rate = max(0, int(rate_raw))
        except ValueError:
            rate = 0

        job = manager.acquire_download(job_id)
        if job is None:
            abort(404, "工单不存在、未开放或已到期停接新下载")

        hot_path = safe_join(manager.hot_dir, os.path.basename(job["hot_path"]))
        if not hot_path or not os.path.isfile(hot_path):
            manager.release_download(job_id)
            abort(404, "副本文件缺失")

        chunk_size = 256 * 1024  # 256 KiB/块，限速更平滑

        def stream():
            try:
                with open(hot_path, "rb") as fh:
                    while True:
                        chunk = fh.read(chunk_size)
                        if not chunk:
                            break
                        yield chunk
                        if rate > 0:
                            time.sleep(len(chunk) / rate)
            finally:
                # 正常读完或客户端断开都会执行：收割线程据此释放/删除副本。
                manager.release_download(job_id)

        response = app.response_class(stream(), mimetype="application/octet-stream")
        response.headers.set(
            "Content-Disposition",
            f'attachment; filename="{job["filename"]}"',
        )
        response.headers["Content-Length"] = str(job["size"])
        response.headers["X-Job-Id"] = job_id
        return response

    return app
