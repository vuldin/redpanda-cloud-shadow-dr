# confluent-kafka >= 2.11 bundles librdkafka >= 2.11 (has metadata.recovery.*).
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY ledger_client.py .
ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["python", "ledger_client.py"]
