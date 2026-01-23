# Crypto Streaming Lakehouse

Um pipeline de dados em tempo real para ingestão, processamento e visualização de trades de criptomoedas da Binance. Construído com foco em escalabilidade, robustez e arquitetura Medallion (Bronze/Silver/Gold), este projeto demonstra como lidar com streaming de dados financeiros usando tecnologias modernas como Kafka, Spark Structured Streaming, Delta Lake e MinIO.

### Data: Dezembro 2025

Tech Stack: Python, Apache Spark 4.0, Kafka (Confluent), Delta Lake, MinIO (S3-compatible), Docker Compose, Streamlit para viewer.

# Visão Geral
Este projeto simula uma lakehouse para dados de cripto:

- Ingestão: Producer envia trades Binance para Kafka em Avro.
- Bronze Layer: Spark streaming ingere raw trades, parseia com UDF custom (little-endian doubles), normaliza preços/timestamps, filtra válidos e salva em Delta Lake.
- Silver Layer: Streaming agrega trades em OHLCV 1min (open/high/low/close/volume/vwap), com watermark e foreachBatch por símbolo.
- Gold Layer: Batch resample 1min para 5min OHLCV, com incremental processing.
- Viewer: App Streamlit local carrega Parquets do Gold, filtra/visualiza com Plotly candlesticks, métricas e export CSV.

Por que escolhi para o portfólio: Mostra handling de dados binários "sujos", streaming fault-tolerant e visualização interativa. Rodou perfeitamente em setup local, processando trades reais da Binance.
Arquitetura

Medallion Layers: Bronze (raw parsed), Silver (validated/aggregated), Gold (business-ready).

# Requisitos

1. Docker & Docker Compose
2. Python 3.10+ (para dev local)
3. Pacotes: streamlit, pandas, plotly (para viewer)

# Setup & Execução

### Clone o repo:

```bash
clone https://github.com/RSangDev/crypto-streaming-lakehouse.git
cd crypto-streaming-lakehouse

```

### Inicie com Docker Compose: 

### Antes de build, rode "bash download_jars.sh" para baixar dependências.

```bash

compose up -d --build

```

### Acessos:
### MinIO Console (http://localhost:9001, user/pass: minioadmin/minioadmin), Spark UI, Kafka (via tools internos).

Verifique Logs:
- Bronze/Silver: docker logs spark-streaming
- Gold: docker logs spark-gold
- Producer envia trades para Kafka automaticamente.

  
Após gerar os logs (cerca de 20 minutos, pare):
```bash
compose down -v
```

# Link para o viewer:
https://view-crypto-streaming.streamlit.app

## Caso queira usar os dados por conta própria:
Clone o viewer usando o link abaixo e insira os dados gerados pela gold ( Baixe pelo MinIO Console, e cole na pasta data do viewer):

https://github.com/RSangDev/view-crypto-streaming


# DEMO Uso
![mermaid-diagram (1)](https://github.com/user-attachments/assets/6beceaa6-3ddc-44b5-ace3-ae11a595e8d9)

- Ingestão: Producer simula trades BTCUSDT — ajuste em producer/main.py para real API Binance.
- Monitoramento: Spark UI para jobs; MinIO para buckets (bronze/silver/gold).
- Viewer: Filtre símbolos/datas, veja candlesticks com volume, métricas (% change, volume total).

