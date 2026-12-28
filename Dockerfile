FROM python:3.13-alpine

WORKDIR /app

# 仅使用 Python 标准库，无需 pip 安装依赖
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    CONFIG_PATH=/app/config/config.json \
    WEB_DIR=/app/web \
    ADMIN_PORT=5210 \
    STRM_ROOT=/strm \
    ALLOWED_CACHE_ROOTS=/data/cache

COPY app.py media_proxy.py ./
COPY web ./web

RUN mkdir -p /app/config /data/cache

EXPOSE 5210 5302 5303

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD wget -q -O /dev/null "http://127.0.0.1:${ADMIN_PORT}/api/overview" || exit 1

CMD ["python3", "-u", "app.py"]
