Crypto Streaming Lakehouse
Project Banner 
Um pipeline de dados em tempo real para ingestão, processamento e visualização de trades de criptomoedas da Binance. Construído com foco em escalabilidade, robustez e arquitetura Medallion (Bronze/Silver/Gold), este projeto demonstra como lidar com streaming de dados financeiros usando tecnologias modernas como Kafka, Spark Structured Streaming, Delta Lake e MinIO.
Autor: Rafael 
Data: Janeiro 2026
Tech Stack: Python, Apache Spark 4.0, Kafka (Confluent), Delta Lake, MinIO (S3-compatible), Docker Compose, Streamlit para viewer.
Visão Geral
Este projeto simula uma lakehouse para dados de cripto:

Ingestão: Producer envia trades Binance para Kafka em Avro.
Bronze Layer: Spark streaming ingere raw trades, parseia com UDF custom (little-endian doubles), normaliza preços/timestamps, filtra válidos e salva em Delta Lake.
Silver Layer: Streaming agrega trades em OHLCV 1min (open/high/low/close/volume/vwap), com watermark e foreachBatch por símbolo.
Gold Layer: Batch resample 1min para 5min OHLCV, com incremental processing.
Viewer: App Streamlit local carrega Parquets do Gold, filtra/visualiza com Plotly candlesticks, métricas e export CSV.

Ideal para portfólio: Mostra handling de dados binários "sujos", streaming fault-tolerant, e visualização interativa. Rodou perfeitamente em setup local, processando trades reais da Binance.
Arquitetura

Medallion Layers: Bronze (raw parsed), Silver (validated/aggregated), Gold (business-ready).
Key Features: Custom Avro parsing para little-endian, heurísticas de normalização, filtros de validade, incremental batches.

Requisitos

Docker & Docker Compose
Python 3.10+ (para dev local)
Pacotes: streamlit, pandas, plotly (para viewer)

Setup & Execução

Clone o repo:textgit clone https://github.com/RafaelAugustSCS/crypto-streaming-lakehouse.git
cd crypto-streaming-lakehouse
Inicie com Docker Compose:textdocker compose up -d --build
Acessos: MinIO Console (http://localhost:9001, user/pass: minioadmin/minioadmin), Spark UI, Kafka (via tools internos).

Verifique Logs:
Bronze/Silver: docker logs spark-streaming
Gold: docker logs spark-gold
Producer envia trades para Kafka automaticamente.

Viewer Streamlit (local):textcd viewer
pip install -r requirements.txt
streamlit run app.py
Carrega Parquets de data/ (copie do MinIO gold bucket manualmente, ou monte volume).

Pare:textdocker compose down -v

Uso

Ingestão: Producer simula trades BTCUSDT — ajuste em producer/main.py para real API Binance.
Monitoramento: Spark UI para jobs; MinIO para buckets (bronze/silver/gold).
Viewer: Filtre símbolos/datas, veja candlesticks com volume, métricas (% change, volume total).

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
