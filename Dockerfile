FROM python:3.12-slim
WORKDIR /app
COPY requirements*.txt ./
RUN pip install --no-cache-dir -r requirements-postgres.txt
COPY sentinel sentinel
COPY migrations migrations
COPY alembic.ini .
CMD ["python","-m","uvicorn","sentinel.api:app","--host","0.0.0.0"]
