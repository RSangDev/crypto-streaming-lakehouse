#!/usr/bin/env python3
# producer/producer.py

import os
import time
import signal
import requests
from typing import Dict, Any

from confluent_kafka import Producer, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.schema_registry import SchemaRegistryClient, Schema
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField


# =============================================================================
# ENV CONFIG
# =============================================================================
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
TOPIC = os.getenv("TOPIC", "binance-trades")
SYMBOL = os.getenv("SYMBOL", "BTCUSDT")

POLL_INTERVAL = int(os.getenv("POLL_INTERVAL_SECONDS", "60"))
HTTP_TIMEOUT = int(os.getenv("HTTP_TIMEOUT_SECONDS", "10"))
MAX_SCHEMA_RETRIES = int(os.getenv("MAX_SCHEMA_RETRIES", "10"))
MAX_TOPIC_RETRIES = int(os.getenv("MAX_TOPIC_RETRIES", "5"))
FLUSH_TIMEOUT = int(os.getenv("FLUSH_TIMEOUT_SECONDS", "10"))

# =============================================================================
# AVRO SCHEMA
# =============================================================================
AVRO_SCHEMA_STR = """{
  "type": "record",
  "name": "Trade",
  "fields": [
    {"name": "symbol", "type": "string"},
    {"name": "price", "type": "double"},
    {"name": "quantity", "type": "double"},
    {"name": "timestamp", "type": "long"}
  ]
}"""

AVRO_SCHEMA = Schema(AVRO_SCHEMA_STR, schema_type="AVRO")

# =============================================================================
# GLOBALS
# =============================================================================
running = True
producer: Producer = None
avro_serializer: AvroSerializer = None


# =============================================================================
# UTILS
# =============================================================================
def now() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S")


def log(msg: str):
    print(f"{now()} | {msg}", flush=True)


def stop_gracefully(signum, frame):
    global running
    log(f"Received signal {signum}, shutting down gracefully...")
    running = False


def safe_float(v, default=0.0) -> float:
    try:
        return float(v)
    except Exception:
        return default


def delivery_report(err, msg):
    if err:
        log(f"[DELIVERY] FAILED: {err}")
    else:
        log(f"[DELIVERY] OK topic={msg.topic()} partition={msg.partition()} offset={msg.offset()}")


# =============================================================================
# SCHEMA REGISTRY
# =============================================================================
def get_sr_client_with_retry(url: str, max_retries: int) -> SchemaRegistryClient:
    client = SchemaRegistryClient({"url": url})

    for attempt in range(1, max_retries + 1):
        try:
            subjects = client.get_subjects()
            log(f"Schema Registry disponível. Subjects: {subjects}")
            return client
        except Exception as e:
            log(f"Schema Registry indisponível ({attempt}/{max_retries}): {e}")
            time.sleep(min(30, 2 ** attempt))

    raise RuntimeError("Schema Registry não ficou disponível após retries")


def register_schema_if_not_exists(sr: SchemaRegistryClient, topic: str):
    subject = f"{topic}-value"
    try:
        versions = sr.get_versions(subject)
        if versions:
            log(f"Schema já registrado em {subject} (versions={versions})")
            return
    except Exception:
        pass

    log(f"Registrando schema em {subject}")
    sr.register_schema(subject, AVRO_SCHEMA)
    log(f"Schema registrado com sucesso em {subject}")


# =============================================================================
# KAFKA ADMIN
# =============================================================================
def create_topic_if_not_exists(bootstrap: str, topic: str, retries: int):
    admin = AdminClient({"bootstrap.servers": bootstrap})

    for attempt in range(1, retries + 1):
        try:
            metadata = admin.list_topics(timeout=10)
            if topic in metadata.topics:
                log(f"Topic '{topic}' já existe")
                return

            fs = admin.create_topics(
                [NewTopic(topic, num_partitions=1, replication_factor=1)]
            )

            fs[topic].result(10)
            log(f"Topic '{topic}' criada com sucesso")
            return

        except Exception as e:
            log(f"Erro criando topic ({attempt}/{retries}): {e}")
            time.sleep(min(30, 2 ** attempt))

    raise RuntimeError("Falha ao criar topic após retries")


# =============================================================================
# PRODUCER LOOP
# =============================================================================
def fetch_and_produce_loop():
    global producer, avro_serializer

    session = requests.Session()
    url = f"https://api.binance.com/api/v3/trades?symbol={SYMBOL}"

    while running:
        try:
            log(f"Fetching trades from Binance: {url}")
            resp = session.get(url, timeout=HTTP_TIMEOUT)
            resp.raise_for_status()

            trades = resp.json()
            if not isinstance(trades, list) or not trades:
                log("Nenhum trade retornado")
                time.sleep(POLL_INTERVAL)
                continue

            produced = 0

            for t in trades:
                value: Dict[str, Any] = {
                    "symbol": SYMBOL,
                    "price": safe_float(t.get("price")),
                    "quantity": safe_float(t.get("qty")),
                    "timestamp": int(t.get("time", time.time() * 1000)),
                }

                try:
                    payload = avro_serializer(
                        value, SerializationContext(TOPIC, MessageField.VALUE)
                    )
                    producer.produce(
                        topic=TOPIC,
                        value=payload,
                        on_delivery=delivery_report,
                    )
                    produced += 1
                except BufferError:
                    producer.flush(FLUSH_TIMEOUT)
                except Exception as e:
                    log(f"Erro ao produzir mensagem: {e}")

            producer.flush(FLUSH_TIMEOUT)
            log(f"Batch enviado: {produced} mensagens")
            time.sleep(POLL_INTERVAL)

        except requests.RequestException as e:
            log(f"Erro HTTP Binance: {e}")
            time.sleep(10)
        except KafkaException as e:
            log(f"KafkaException: {e}")
            time.sleep(5)
        except Exception as e:
            log(f"Erro inesperado no loop: {e}")
            time.sleep(5)

    log("Encerrando loop, flush final...")
    producer.flush(FLUSH_TIMEOUT)


# =============================================================================
# MAIN
# =============================================================================
def main():
    global producer, avro_serializer

    signal.signal(signal.SIGTERM, stop_gracefully)
    signal.signal(signal.SIGINT, stop_gracefully)

    log("Starting Kafka Producer")
    log(f"bootstrap={KAFKA_BOOTSTRAP} | schema_registry={SCHEMA_REGISTRY_URL} | topic={TOPIC}")

    sr_client = get_sr_client_with_retry(SCHEMA_REGISTRY_URL, MAX_SCHEMA_RETRIES)
    register_schema_if_not_exists(sr_client, TOPIC)
    create_topic_if_not_exists(KAFKA_BOOTSTRAP, TOPIC, MAX_TOPIC_RETRIES)

    avro_serializer = AvroSerializer(sr_client, AVRO_SCHEMA_STR)

    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

    fetch_and_produce_loop()


if __name__ == "__main__":
    main()
