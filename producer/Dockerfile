# producer/Dockerfile
FROM python:3.12-slim

RUN pip install --no-cache-dir confluent-kafka[avro] websocket-client

COPY producer.py /app/producer.py

CMD ["python", "/app/producer.py"]