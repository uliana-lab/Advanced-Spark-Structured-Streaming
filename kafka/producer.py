from kafka import KafkaProducer

producer = KafkaProducer(bootstrap_servers="localhost:9092")

with open("data/events_dirty.json", "rb") as f:   # rb = read raw bytes
    for line in f:
        producer.send("events_dirty", line.strip())  # one line = one message

producer.flush()  # wait until everything is sent
print("Done")
