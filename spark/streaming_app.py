from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, get_json_object, when, window, session_window
from schema import event_schema


spark = (SparkSession.builder
    .appName("AdvancedStreaming")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1")
    .config("spark.sql.shuffle.partitions", 4)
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

# Apply the schema: JSON text becomes columns
parsed = (events
    .withColumn("e", from_json("raw_value", event_schema))
    .select("raw_value", "e.*")
    .withColumn("event_time", col("event_time").cast("timestamp"))
    .withColumn("temp_number", col("temperature").cast("double")))

# The first rule that matches gives the reason; no match = null = valid
checked = parsed.withColumn("reason",
    when(get_json_object("raw_value", "$").isNull(), "malformed JSON")
    .when(col("event_time").isNull(), "missing or invalid event_time")
    .when(col("device_id").isNull(), "missing device_id")
    .when(col("temperature").isNotNull() & col("temp_number").isNull(), "temperature is not a number")
    .when(col("temp_number") == -999, "temperature is -999 (sensor error)"))

valid = checked.filter(col("reason").isNull()).select("device_id", "event_time", "temp_number", "country")
invalid = checked.filter(col("reason").isNotNull()).select("raw_value", "reason")

# Invalid events go to JSON files
invalid_query = (invalid.writeStream
    .format("json")
    .option("path", "output/invalid")
    .option("checkpointLocation", "checkpoints/invalid")
    .start())

# Wait up to 10 minutes (in event time) for late events
valid_wm = valid.withWatermark("event_time", "10 minutes")

# Count events per device in fixed 5-minute windows
tumbling = (valid_wm
    .groupBy(window("event_time", "5 minutes"), "device_id")
    .count())

tumbling_query = (tumbling.writeStream
    .format("json")
    .outputMode("append")  # write each window once, when it is final
    .option("path", "output/tumbling")
    .option("checkpointLocation", "checkpoints/tumbling")
    .start())

# Same count, but a new 5-minute window starts every minute
sliding = (valid_wm
    .groupBy(window("event_time", "5 minutes", "1 minute"), "device_id")
    .count())

sliding_query = (sliding.writeStream
    .format("json")
    .outputMode("append")
    .option("path", "output/sliding")
    .option("checkpointLocation", "checkpoints/sliding")
    .start())

# A session closes after 2 minutes without events from that device
session = (valid_wm
    .groupBy(session_window("event_time", "5 minutes"), "device_id")
    .count())

session_query = (session.writeStream
    .format("json")
    .outputMode("append")
    .option("path", "output/session")
    .option("checkpointLocation", "checkpoints/session")
    .start())

    # TEMPORARY: output mode test
mode_test = (session.writeStream
    .format("console")
    .outputMode("update")
    .start())

spark.streams.awaitAnyTermination()  # keep both queries running