FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir boto3==1.35.* duckdb==1.1.*
COPY ingest.py .
CMD ["python", "ingest.py"]
