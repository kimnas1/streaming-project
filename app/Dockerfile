FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY . .

# shared volume with Spark (uid 185) - keep its ownership if we create it first
RUN mkdir -p /data && chown 185:185 /data
