from pyspark.sql import functions as F
from pyspark.sql.functions import col, lit
from pyspark.sql.types import DoubleType

def run_silver(spark):
    bronze_path = "s3a://bronze/trades"
    silver_path = "s3a://silver/ohlcv_1min"
    checkpoint_path = "s3a://silver/_checkpoints/ohlcv_1min"

    print(f"🚀 Iniciando Silver streaming de {bronze_path} para {silver_path}")

    bronze_df = (
        spark.readStream
        .format("delta")
        .load(bronze_path)
    )

    bronze_df.printSchema()

    # --- Usar price_norm e event_time que o Bronze agora produz
    cleaned_df = (
        bronze_df
        .filter(
            col("symbol").isNotNull() &
            col("price_norm").isNotNull() & (col("price_norm") > 0) &
            col("quantity").isNotNull() & (col("quantity") > 0) &
            col("event_time").isNotNull()
        )
        .withColumn("batch_time", F.current_timestamp())
        .withColumn("ingestion_date", F.to_date(F.current_timestamp()))
    )

    # janela/watermark (ajuste conforme necessidade)
    WINDOW = "60 seconds"
    WATERMARK = "2 minutes"

    # --- Agregação determinística: open/close via min_by/max_by sobre event_time
    # Note: min_by / max_by estão disponíveis em Spark 3.x
    ohlcv = (
        cleaned_df
        .withWatermark("event_time", WATERMARK)
        .groupBy(
            F.window(col("event_time"), WINDOW),
            col("symbol"),
            col("ingestion_date")
        )
        .agg(
            F.expr("min_by(price_norm, event_time)").alias("open"),   # first by time
            F.max("price_norm").alias("high"),
            F.min("price_norm").alias("low"),
            F.expr("max_by(price_norm, event_time)").alias("close"),  # last by time
            F.sum(col("quantity")).cast(DoubleType()).alias("volume"),
            F.count("*").alias("trade_count"),
            F.sum(col("price_norm") * col("quantity")).alias("notional")  # traded value for vwap
        )
        .withColumn("vwap", F.when(col("volume") > 0, col("notional") / col("volume")).otherwise(lit(None)))
        .filter(col("volume") > 0)
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("symbol"),
            col("ingestion_date"),
            col("open"),
            col("high"),
            col("low"),
            col("close"),
            col("volume"),
            col("trade_count"),
            col("notional"),
            col("vwap")
        )
    )

    print("📊 Agregação OHLCV configurada. Schema:")
    ohlcv.printSchema()

    # foreachBatch com escrita coalescida por símbolo (opcional)
    def log_and_write_batch(batch_df, batch_id):
        row_count = batch_df.count()
        print(f"🔍 Batch ID: {batch_id} | Rows agregadas: {row_count}")
        if row_count == 0:
            return

        # Diagnósticos extras: contagem de nulls em preços (deve ser 0 pós-filtro, mas check)
        null_prices = batch_df.filter(col("open").isNull() | col("high").isNull() | col("low").isNull() | col("close").isNull()).count()
        if null_prices > 0:
            print(f"⚠️ {null_prices} rows com preços null no batch agregados — investigue upstream")

        symbols = [r["symbol"] for r in batch_df.select("symbol").distinct().collect()]
        print(f"ℹ️ Symbols neste batch: {symbols}")

        for sym in symbols:
            sub = batch_df.filter(col("symbol") == sym)
            cnt = sub.count()
            print(f"   → Writing symbol={sym} rows={cnt}")

            # escrever 1 arquivo por símbolo por ingestion_date (evita small-files)
            sub.coalesce(1).write \
               .format("delta") \
               .mode("append") \
               .option("mergeSchema", "true") \
               .option("maxRecordsPerFile", 1000000) \
               .partitionBy("ingestion_date", "symbol") \
               .save(silver_path)

            print(f"     ✅ wrote symbol={sym}")

        print(f"✅ Batch {batch_id} escrito com sucesso: {row_count} rows across {len(symbols)} symbols")

    query = (
        ohlcv.writeStream
        .outputMode("append")
        .foreachBatch(log_and_write_batch)
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime="60 seconds")
        .start()
    )

    print("💾 Silver stream iniciado (foreachBatch, trigger=60s).")
    return query