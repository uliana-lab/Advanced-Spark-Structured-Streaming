from pyspark.sql import SparkSession

spark = (SparkSession.builder
    .appName("AdvancedStreaming")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
    .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")  # hide INFO/WARN messages

# Read the topic as a stream
raw = (spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "events_dirty")
    .option("startingOffsets", "earliest") 
    .load())

# Kafka gives bytes, so convert them to text
events = raw.selectExpr("CAST(value AS STRING) AS raw_value")

query = (events.writeStream
    .format("console")
    .option("truncate", False)  # show full lines
    .start())

query.awaitTermination() 