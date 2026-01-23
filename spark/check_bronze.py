# dentro do pyspark shell ou spark-submit com script pequeno
df = spark.read.format("delta").load("s3a://bronze/trades")
df.selectExpr(
  "count(*) as total",
  "sum(case when event_time is not null then 1 else 0 end) as with_event",
  "min(timestamp_ms) as min_ts",
  "max(timestamp_ms) as max_ts"
).show(truncate=False)

# ver exemplo de rows sem event_time (hex do value_clean ajuda a correlacionar)
df.filter("event_time is null").selectExpr(
  "count(*) as missing",
  "min(timestamp_ms) as min_ts_missing",
  "max(timestamp_ms) as max_ts_missing"
).show(truncate=False)

df.filter("event_time is null").selectExpr(
  "symbol", "timestamp_ms", "timestamp_raw", "hex(value_clean) as hex_clean"
).show(10, False)
