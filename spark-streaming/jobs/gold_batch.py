def run_gold(spark):
    silver_path = "s3a://silver/ohlcv_1min"
    gold_path = "s3a://gold/final"

    try:
        spark.read.format("delta").load(silver_path).limit(1)
    except Exception:
        raise RuntimeError("Silver not ready")

    silver_df = spark.read.format("delta").load(silver_path)

    gold_df = (
        silver_df
        .groupBy("symbol")
        .agg({"close": "last", "volume": "sum"})
    )

    (gold_df.write
        .format("delta")
        .mode("overwrite")
        .save(gold_path))
