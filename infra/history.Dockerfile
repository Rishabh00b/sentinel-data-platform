FROM python:3.12-slim
WORKDIR /app
COPY requirements-history.txt .
RUN pip install --no-cache-dir -r requirements-history.txt
COPY scripts/history.py scripts/history.py
