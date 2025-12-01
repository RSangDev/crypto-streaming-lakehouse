from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import SerializationContext, MessageField
import websocket
import json
import time

SCHEMA_REGISTRY_URL = 'http://schema-registry:8081'
KAFKA_BOOTSTRAP = 'kafka:9092'
TOPIC = 'binance-trades'

# Schema Avro
AVRO_SCHEMA = """
{
  "type": "record",
  "name": "Trade",
  "fields": [
    {"name": "symbol", "type": "string"},
    {"name": "price", "type": "double"},
    {"name": "quantity", "type": "double"},
    {"name": "timestamp", "type": "long", "logicalType": "timestamp-millis"}
  ]
}
"""

def delivery_report(err, msg):
    if err is not None:
        print('Falha ao entregar mensagem: {}'.format(err))
    else:
        print('Mensagem entregue no {} [{}]'.format(msg.topic(), msg.partition()))

def on_message(ws, message):
    data = json.loads(message)
    if 'k' in data:
        trade = {
            "symbol": data['s'],
            "price": float(data['k']['c']),
            "quantity": float(data['k']['q']),
            "timestamp": int(data['E'])
        }
        producer.produce(
            TOPIC,
            value=avro_serializer(trade, SerializationContext(TOPIC, MessageField.VALUE)),
            callback=delivery_report
        )
        producer.poll(1)

def main():
    sr_client = SchemaRegistryClient({'url': SCHEMA_REGISTRY_URL})
    avro_serializer = AvroSerializer(sr_client, AVRO_SCHEMA)

    producer_conf = {'bootstrap.servers': KAFKA_BOOTSTRAP}
    global producer
    producer = Producer(producer_conf)

    # Registra o schema no Schema Registry
    sr_client.register_schema(TOPIC + '-value', AVRO_SCHEMA)

    ws = websocket.WebSocketApp(
        "wss://stream.binance.com:9443/ws/btcusdt@kline_1m",
        on_message=on_message
    )
    ws.run_forever()

if __name__ == "__main__":
    main()