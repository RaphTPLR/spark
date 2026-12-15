import argparse
import os

from kafka import KafkaConsumer


parser = argparse.ArgumentParser()
parser.add_argument("topic")
args = parser.parse_args()

consumer = KafkaConsumer(args.topic, bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
                         auto_offset_reset="earliest", group_id=None,
                         value_deserializer=lambda value: value.decode("utf-8"))
for message in consumer:
    print(message.value, flush=True)
