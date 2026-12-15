import argparse
import json
import os
import re

from hdfs import InsecureClient
from kafka import KafkaConsumer


TOPICS = {"transformed": "weather_transformed", "history": "weather_history_raw",
          "anomalies": "weather_anomalies"}
FILES = {"transformed": "alerts.json", "history": "weather_history_raw/history.jsonl",
         "anomalies": "anomalies/{year}/{month}/anomalies.json"}


def segment(value):
    value = re.sub(r"[^\w-]", "_", value.strip(), flags=re.UNICODE)
    if not value or value in {".", ".."}:
        raise ValueError("Ville ou pays invalide")
    return value


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=TOPICS)
    parser.add_argument("--limit", type=int)
    args = parser.parse_args()
    client = InsecureClient(os.getenv("WEBHDFS_URL", "http://namenode:9870"), user="root")
    consumer = KafkaConsumer(
        TOPICS[args.mode], bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
        group_id=f"hdfs-{args.mode}", auto_offset_reset="earliest", enable_auto_commit=False,
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
    )
    count = 0
    for record in consumer:
        message = record.value
        if not message.get("city") or not message.get("country"):
            consumer.commit()
            continue
        path = f"/hdfs-data/{segment(message['country'])}/{segment(message['city'])}/"
        if args.mode == "anomalies":
            date = message["event_time"][:10]
            path += FILES[args.mode].format(year=date[:4], month=date[5:7])
        else:
            path += FILES[args.mode]
        client.makedirs(path.rsplit("/", 1)[0])
        client.write(path, data=json.dumps(message, ensure_ascii=False) + "\n",
                     append=client.status(path, strict=False) is not None,
                     encoding="utf-8")
        consumer.commit()
        count += 1
        print(f"{count} : {path}", flush=True)
        if args.limit and count >= args.limit:
            break


if __name__ == "__main__":
    main()
