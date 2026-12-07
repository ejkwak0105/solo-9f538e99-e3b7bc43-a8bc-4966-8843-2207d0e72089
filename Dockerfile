FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    COLD_DIR=/cold \
    HOT_DIR=/hot

WORKDIR /app

COPY requirements.txt /app/
RUN pip install --no-cache-dir -r requirements.txt

COPY app /app/app
COPY wsgi.py /app/wsgi.py
COPY scripts/seed_cold.py /usr/local/bin/seed_cold.py
COPY tests/selfcheck.py /app/tests/selfcheck.py

# 冷盘在镜像内预置；compose 用命名卷 + :ro 覆盖挂载（首次启动由 entrypoint 初始化）。
RUN python3 /usr/local/bin/seed_cold.py /image-cold && \
    mkdir -p /cold /hot

COPY scripts/entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh

VOLUME ["/cold", "/hot"]
EXPOSE 8000
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
# 单 worker + 线程：管理器的调度/收割线程必须与 Web 请求在同一进程内共享状态。
CMD ["gunicorn", "-w", "1", "-k", "gthread", "--threads", "16", "--timeout", "1200", "-b", "0.0.0.0:8000", "wsgi:app"]
