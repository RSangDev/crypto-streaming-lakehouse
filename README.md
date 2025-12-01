# Crypto Streaming Lakehouse

Pipeline completo de ingestão, processamento e armazenamento de dados de criptomoedas — combinando streaming, batch e armazenamento no estilo “lakehouse”.

## 🚀 Visão geral
- Ingestão via Kafka (producer → broker)  
- Processamento e ETL com Apache Spark + Airflow  
- Armazenamento de dados brutos e transformados no MinIO (S3-like)  
- Organização em parquet/partições (day / hour) para analytics e historização  

## 🧰 Tecnologias
- Python 3.12  
- Apache Airflow  
- Apache Spark  
- Kafka  
- MinIO (S3-compatible)  
- Docker / docker-compose  

## 🛠️ Setup (local / dev)

```bash
git clone https://github.com/RSangDev/crypto-streaming-lakehouse.git
cd crypto-streaming-lakehouse
# configure .env com credenciais (sem versionar!)
docker compose up -d
docker compose exec airflow airflow dags list  # verificar DAGs
docker compose exec airflow airflow dags trigger crypto_pipeline_docker  # roda pipeline
