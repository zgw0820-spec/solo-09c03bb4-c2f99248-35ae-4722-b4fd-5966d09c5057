FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

# 先装依赖(利用层缓存)
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# 再拷源码
COPY app /app/app

# 网关: FastAPI(8000) 生命周期内启动 Modbus TCP 网关(5020)
# 从站: python -m app.slave (Modbus 502 + 管理 HTTP 8081)
EXPOSE 8000 5020 502 8081

# 默认启动网关; compose 中 slave 服务覆盖为 python -m app.slave
CMD ["uvicorn", "app.api:app", "--host", "0.0.0.0", "--port", "8000"]
