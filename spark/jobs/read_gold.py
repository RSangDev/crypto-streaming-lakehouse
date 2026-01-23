from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("read_gold").config("fs.s3a.threads.keepalivetime", "60").config("fs.s3a.connection.timeout", "200")    .getOrCreate()

df = spark.read.format("delta").load("s3a://gold/ohlcv_5min")

print("Count no Gold:", df.count())
df.printSchema()
df.show(5, truncate=False)

spark.stop()