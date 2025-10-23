
# Real-Time Air Quality Data Pipeline (MongoDB → Kafka → Astra DB)

This project builds a **real-time data pipeline** that collects **air quality data** from the [Open-Meteo Air Quality API](https://open-meteo.com/en/docs/air-quality-api) for **Nairobi** and **Mombasa**, stores it in **MongoDB**, streams it through **Kafka**, and loads it into **DataStax Astra DB** using its **Data API**.

---

## Project Overview

### Components
- **Data Source**: Open-Meteo Air Quality API  
- **Data Storage**: MongoDB Atlas  
- **Data Streaming**: Apache Kafka  
- **Data Warehouse**: DataStax Astra DB (NoSQL)
- **Language**: Python

---

## Project Structure

```

air_quality_pipeline/
│
├── kafka/                         # (ignored in .gitignore)
├── producer.py                    # Fetches API data, stores in MongoDB, and sends to Kafka
├── consumer.py                    # Reads Kafka messages and loads into Astra DB
├── .env                           # Environment variables (excluded from Git)
├── .gitignore                     # Files/folders ignored by Git
└── README.md                      # Project documentation

````

---

## How It Works

1. **Producer Script (`producer.py`)**
   - Fetches hourly air quality data for Nairobi and Mombasa.
   - Inserts the latest record into **MongoDB Atlas**.
   - Publishes the record to a **Kafka topic** named `air_quality`.

2. **Consumer Script (`consumer.py`)**
   - Listens to the `air_quality` Kafka topic.
   - Inserts incoming messages into **Astra DB** via the **Data API**.

---

## Prerequisites

Before running the project, ensure you have:

- Python 3.9 or later  
- MongoDB Atlas cluster (free tier works fine)  
- Apache Kafka running locally  
- DataStax Astra DB account and a database with **Data API enabled**  
- A `.env` file with credentials

---

## Environment Variables (`.env`)

Create a `.env` file in the project root with the following content:

```bash
# MongoDB Atlas connection
MONGO_URI="your_mongodb_connection_string"

# Kafka configuration
KAFKA_TOPIC=air_quality
KAFKA_SERVER=localhost:9092

# Astra DB configuration
ASTRA_DB_TOKEN="your_astra_db_token"
ASTRA_DB="your_astra_db_endpoint_url"
````

---

## Running the Pipeline

### 1. Install dependencies

```bash
pip install requests pandas pymongo kafka-python astrapy python-dotenv
```

### 2. Start Kafka and Zookeeper

If you’re using Docker, you can run:

```bash
docker compose up -d
```

or start Kafka manually if installed locally.

### 3. Run the producer

```bash
python3 producer.py
```

### 4. Run the consumer (in another terminal)

```bash
python3 consumer.py
```

Both scripts will now stream data continuously.

---

## Example Output

**Producer Terminal:**

```
Stored in MongoDB: {'city': 'Nairobi', 'timestamp': '2025-10-23T17:00:00Z', 'pm2_5': 22.1, ...}
Sent to Kafka: {'city': 'Nairobi', 'timestamp': '2025-10-23T17:00:00Z', 'pm2_5': 22.1, ...}
```

**Consumer Terminal:**

```
Connected to Astra DB Data API
Connected to Kafka broker and listening to 'air_quality' topic...
Inserted into Astra DB: {'city': 'Nairobi', 'timestamp': '2025-10-23T17:00:00Z', 'pm2_5': 22.1, ...}
```

---

## .gitignore Example

Make sure your `.gitignore` file contains:

```
.env
__pycache__/
kafka/
*.pyc
```

---

## Notes

* Data is fetched hourly (`time.sleep(3600)` in the producer).
* Ensure Kafka is running before executing the producer and consumer scripts.
* MongoDB and Astra DB credentials must be valid.
* To stop the pipeline, press `CTRL + C`.

---

## Future Improvements

* Add Grafana dashboard for visualization.
* Include error handling and retries.
* Add Docker Compose setup for the entire stack.



