from kafka import KafkaConsumer
from astrapy import DataAPIClient
import json
import os
from dotenv import load_dotenv #optional

load_dotenv() #optional

# Astra DB (Data API) Setup/ DataStax Astra
ASTRA_DB_TOKEN = os.getenv("ASTRA_DB_TOKEN")  # export this in your terminal
ASTRA_DB_ENDPOINT = os.getenv("ASTRA_DB")

# Initialize Astra client
client = DataAPIClient(ASTRA_DB_TOKEN)
db = client.get_database_by_api_endpoint(ASTRA_DB_ENDPOINT)
collection = db.get_collection("air_quality_data")

print("Connected to Astra DB Data API")

# Kafka Consumer Setup 
consumer = KafkaConsumer(
    "air_quality",
    bootstrap_servers=["localhost:9092"],
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="air_quality_group",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print("Connected to Kafka broker and listening to 'air_quality' topic...")

# Insert into Astra DB Collection 
for message in consumer:
    data = message.value

    try:
        # Each Kafka message is a JSON document — just insert it directly
        collection.insert_one(data)
        print(f"Inserted into Astra DB: {data}")

    except Exception as e:
        print(f"Failed to insert record: {e}")
