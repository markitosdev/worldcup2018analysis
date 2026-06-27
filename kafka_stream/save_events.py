#!/usr/bin/env python

from datetime import datetime

from confluent_kafka import Consumer
from pymongo import MongoClient
import ast

TOPIC_NAME = "worldcup-events"
CONFIG = {
        "group.id": "mongodb-consumer-group",
        "bootstrap.servers": "localhost:9092",
    }

consumer = Consumer(CONFIG)

def save_events():
    consumer.subscribe([TOPIC_NAME])
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                print("Waiting for messages...")
            elif msg.error():
                print(f"ERROR: {msg.error()}")
            else:
                event_id = msg.value().decode('utf-8')
                event_data = ast.literal_eval(msg.key().decode('utf-8'))
                print(f"Consumed event from topic {TOPIC_NAME}: {event_data}")
                save_event(event_id, event_data)
                msg.commit()
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()


def save_event(event_id, event_data):
    client = MongoClient("mongodb://127.0.0.1:27017/")
    db = client["worldcup2018"]
    collection = db["events"]

    doc = {
        "_id": event_id,
        "data": event_data,
        "created_at": datetime.now()
    }
    result = collection.insert_one(doc)
    print(f"Inserted ID: {result.inserted_id}")
    client.close()

if __name__ == "__main__":
    save_events()

