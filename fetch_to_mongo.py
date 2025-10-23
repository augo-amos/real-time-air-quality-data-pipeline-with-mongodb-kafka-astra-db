import requests
import pandas as pd
from pymongo import MongoClient
from datetime import datetime
from kafka import KafkaProducer
import json
import time
import os

# MongoDB Atlas Setup
MONGO_URI = os.getenv("MONGO_URI")
mongo_client = MongoClient(MONGO_URI)
db = mongo_client["air_quality_db"]
collection = db["measurements"]

# JSON Serializer for Kafka
def json_serializer(obj):
    if isinstance(obj, datetime):
        return obj.isoformat()
    raise TypeError(f"Type {type(obj)} not serializable")

# Kafka Setup
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v, default=json_serializer).encode('utf-8')
)

# API URLs
locations = {
    "Nairobi": "https://air-quality-api.open-meteo.com/v1/air-quality?latitude=-1.286389&longitude=36.817223&hourly=pm2_5,pm10,ozone,carbon_monoxide,nitrogen_dioxide,sulphur_dioxide,uv_index",
    "Mombasa": "https://air-quality-api.open-meteo.com/v1/air-quality?latitude=-4.043477&longitude=39.668206&hourly=pm2_5,pm10,ozone,carbon_monoxide,nitrogen_dioxide,sulphur_dioxide,uv_index"
}

# Fetch & Store Function
def fetch_and_store():
    for city, url in locations.items():
        response = requests.get(url)
        data = response.json()

        latest_index = -1  # latest hour
        record = {
            "city": city,
            "timestamp": datetime.fromisoformat(data['hourly']['time'][latest_index]),
            "pm2_5": data['hourly']['pm2_5'][latest_index],
            "pm10": data['hourly']['pm10'][latest_index],
            "ozone": data['hourly']['ozone'][latest_index],
            "co": data['hourly']['carbon_monoxide'][latest_index],
            "no2": data['hourly']['nitrogen_dioxide'][latest_index],
            "so2": data['hourly']['sulphur_dioxide'][latest_index],
            "uv_index": data['hourly']['uv_index'][latest_index]
        }

        # Store in MongoDB
        inserted_id = collection.insert_one(record).inserted_id
        print(f"Stored in MongoDB: {record}")

        # Prepare record for Kafka (remove _id)
        kafka_record = record.copy()
        # no _id field to remove, but just in case Mongo added one automatically:
        kafka_record.pop("_id", None)

        # Send to Kafka
        producer.send('air_quality', kafka_record)
        print(f"Sent to Kafka: {kafka_record}")

# Main Loop
if __name__ == "__main__":
    while True:
        fetch_and_store()
        time.sleep(3600)  # wait 1 hour
