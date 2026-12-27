# Lab: Advanced Spark Structured Streaming

## 1. Application and how to run it

The application is `spark/streaming_app.py`, with the schema in `spark/schema.py`. It reads events from Kafka, separates valid from invalid events, and counts valid events per device with three window types.

**Versions:** Spark 3.5.1, Java 17, Python 3.9, Kafka in Docker (`localhost:9092`)

```bash
# 1. Start Kafka and create the topic
docker start kafka
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic events_dirty --partitions 1 --bootstrap-server localhost:9092

# 2. Install the libraries
pip install pyspark==3.5.1 kafka-python

# 3. Send the data (only once)
python kafka/producer.py

# 4. Start the application (Ctrl+C to stop)
python spark/streaming_app.py
```

Results are written to `output/`. Samples are in `samples/`.

## 2. Rejected data

```json
{"raw_value":"THIS_IS_NOT_JSON","reason":"malformed JSON"}
```

This event was rejected because it is not valid JSON, so Spark cannot read any fields from it. The original message is kept with the reason, and the application continues with the other events.

## 3. Window output samples

All three queries count events per `device_id`, using event time, a 10-minute watermark and `append` mode. I used `append` because it writes each window once, when it is final, and it works with files.

**Tumbling** (5 minutes)
```json
{"window":{"start":"2025-12-17T12:00:00.000+01:00","end":"2025-12-17T12:05:00.000+01:00"},"device_id":"sensor-47","count":3}
```

**Sliding** (5 minutes, new window every 1 minute)
```json
{"window":{"start":"2025-12-17T12:01:00.000+01:00","end":"2025-12-17T12:06:00.000+01:00"},"device_id":"sensor-47","count":2}
```

**Session** (2-minute inactivity gap)
```json
{"session_window":{"start":"2025-12-17T12:00:07.065+01:00","end":"2025-12-17T12:02:07.065+01:00"},"device_id":"sensor-47","count":1}
```

## 4. Comparison

`sensor-47` has events at 12:00:07, 12:02:07 and 12:04:07. Each window type groups them differently:

| Window | How the events were grouped | Use case |
|---|---|---|
| Tumbling | One window with count 3, because all three are in the same 5-minute block | Report of events every 5 minutes |
| Sliding | Several overlapping windows, so each event is counted 5 times | Alert based on the last 5 minutes |
| Session | Three sessions with count 1, because each gap is just over 2 minutes | Finding periods when a sensor is active |

## 5. Watermark and late events

The latest event was at 13:29:07, so with a 10-minute delay the watermark was 13:19:07. I then sent two late events:

- **12:03:00 was dropped.** Its window (12:00–12:05) ended before the watermark, so it was already final and the count stayed at 3.
- **13:22:00 was counted.** Its window (13:20–13:25) was still open, so the count went from 1 to 2.

A late event is only dropped if its window has already closed.