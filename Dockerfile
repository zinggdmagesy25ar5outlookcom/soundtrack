FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    MUSICDL_DOWNLOAD_DIR=/app/downloads \
    HOST=0.0.0.0

WORKDIR /app

# ffmpeg: 个别源的 m4a 需要转封装；ca-certificates: 抓歌要 https
RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg ca-certificates \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY . /app
RUN mkdir -p /app/downloads /app/data

EXPOSE 8000
# 平台会注入 $PORT；本地直接跑默认 5000
CMD ["python", "app.py"]
