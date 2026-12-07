"""Gunicorn/Flask 入口：工厂创建并启动管理器线程。"""

import os

from app import create_app

app = create_app()

if __name__ == "__main__":
    app.run(
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "8000")),
        threaded=True,
    )
