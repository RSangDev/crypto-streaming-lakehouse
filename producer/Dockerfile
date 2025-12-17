FROM python:3.11-slim

# Dependências nativas do confluent-kafka
RUN apt-get update && apt-get install -y \
    gcc \
    libc6-dev \
    librdkafka-dev \
    curl \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Dependências Python
RUN pip install --no-cache-dir \
    confluent-kafka \
    confluent-kafka[avro] \
    requests

COPY producer.py .

CMD ["python", "producer.py"]
