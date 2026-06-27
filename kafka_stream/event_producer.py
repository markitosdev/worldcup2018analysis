import random
from confluent_kafka import Producer
import pandas as pd
import uuid
import json
import time
from pathlib import Path


TOPIC_NAME = "worldcup-events"
CONFIG = {
        "bootstrap.servers": "localhost:9092",
        "acks": "all"
    }

producer = Producer(CONFIG)

def produce_events():
    
    all_events = read_all_events()
    if all_events is None:
        raise FileNotFoundError("The events_World_Cup.csv file was not found. Please ensure it exists in the current directory.")
    
    match_ids = get_match_ids(all_events)

    for index, match_id in enumerate(match_ids):
        print(f"Producing events for matchId: {match_id} with index {index} out of {len(match_ids)}")
        match_events = all_events[all_events["matchId"] == match_id]

        for index, event in match_events.iterrows():
            event_data = event.to_dict()
            produce_event(event_data)
            time.sleep(random.uniform(0.01, 1))

        print(f"Finished producing events for matchId: {match_id}")
        time.sleep(random.uniform(1, 3))
    
    producer.flush()

    return


def produce_event(event_data: dict):
    producer.produce(TOPIC_NAME, event_data["id"], json.dumps(event_data), callback=delivery_callback)
    producer.poll(0)


def read_all_events():
    csv_path = Path(__file__).parent / "events_World_Cup.csv"
    try:
        all_events = pd.read_csv(csv_path)
        all_events["eventTime"] = all_events["matchPeriod"] + all_events["eventSec"].astype(str)      
        all_events["id"] = all_events.apply(lambda x: str(uuid.uuid4()), axis=1)  
    except FileNotFoundError:
        print("File not found. Please ensure 'events_World_Cup.csv' exists in the current directory.")
        return None
    return all_events.sort_values(by=["matchId", "eventTime"])


def get_match_ids(all_events: pd.DataFrame):
    return all_events["matchId"].unique().tolist()


def delivery_callback(err, msg):
    if err:
        print("ERROR: Message failed delivery: {}".format(err))
    else:
        print("Produced event to topic {topic}: key = {key:12} value = {value:12}".format(
            topic=msg.topic(), key=msg.key().decode("utf-8"), value=msg.value().decode("utf-8")))

if __name__ == "__main__":
    produce_events()