# Real-Time Weather Data Pipeline using Kafka & Docker

## Overview

This project demonstrates a real-time data engineering pipeline that:

1. Fetches live weather data from the Open-Meteo API.
2. Publishes weather events to Apache Kafka.
3. Consumes weather events from Kafka.
4. Stores the weather data as JSON records on the local filesystem.
5. Runs entirely inside Docker containers.

---

## Architecture

```text
                +------------------+
                |  Open-Meteo API  |
                +--------+---------+
                         |
                         v
                +------------------+
                | Kafka Producer   |
                | (Python)         |
                +--------+---------+
                         |
                         v
                +------------------+
                | Apache Kafka     |
                | (KRaft Mode)     |
                +--------+---------+
                         |
                         v
                +------------------+
                | Kafka Consumer   |
                | (Python)         |
                +--------+---------+
                         |
                         v
                +------------------+
                | JSON Output File |
                +------------------+
```

---

## Technologies Used

* Python 3.10
* Apache Kafka 4.x (KRaft Mode)
* Docker
* Docker Compose
* Open-Meteo API
* kafka-python
* requests

---

## Project Structure

```text
project/
│
├── docker-compose.yml
├── Dockerfile
├── producer.py
├── consumer.py
├── wait-for-kafka.sh
├── requirements.txt
├── README.md
│
└── output/
    └── weather_data.json
```

---

## Weather API

Data is fetched from:

https://open-meteo.com/

Example request:

```bash
https://api.open-meteo.com/v1/forecast?latitude=28.9931&longitude=77.0151&current=temperature_2m,relative_humidity_2m,pressure_msl,wind_speed_10m
```

Location:

* Latitude: 28.9931
* Longitude: 77.0151

---

## Kafka Topic

Topic Name:

```text
weather
```

---

## Docker Setup

### Build Containers

```bash
docker compose build
```

### Start Services

```bash
docker compose up -d
```

### Check Running Containers

```bash
docker ps
```

### View Logs

Kafka:

```bash
docker logs -f kafka-kraft
```

Producer:

```bash
docker compose logs -f python-producer
```

Consumer:

```bash
docker compose logs -f python-consumer
```

---

## Producer Workflow

The producer:

1. Calls the Open-Meteo API.
2. Extracts:

   * Temperature
   * Humidity
   * Pressure
   * Wind Speed
3. Adds a timestamp.
4. Publishes the data to Kafka.
5. Repeats every 60 seconds.

Example message:

```json
{
  "latitude": 28.9931,
  "longitude": 77.0151,
  "temperature": 36.2,
  "humidity": 58,
  "pressure": 1006.4,
  "wind_speed": 12.1,
  "timestamp": "2026-06-17T18:45:00"
}
```

---

## Consumer Workflow

The consumer:

1. Reads messages from Kafka topic `weather`.
2. Deserializes JSON messages.
3. Appends records to a local JSON file.
4. Prints received data to the console.

Output file:

```text
/data/weather_data.json
```

Example output:

```json
{"temperature":36.2,"humidity":58,"pressure":1006.4}
{"temperature":35.9,"humidity":60,"pressure":1005.8}
{"temperature":35.7,"humidity":61,"pressure":1005.5}
```

---

## Dockerfile

Required Python packages:

```dockerfile
RUN pip install --no-cache-dir \
    kafka-python \
    requests
```

---

## Requirements

```text
kafka-python
requests
```

---

## Creating Kafka Topic

Check topics:

```bash
docker exec -it kafka-kraft \
/opt/kafka/bin/kafka-topics.sh \
--bootstrap-server localhost:9092 \
--list
```

Create topic:

```bash
docker exec -it kafka-kraft \
/opt/kafka/bin/kafka-topics.sh \
--bootstrap-server localhost:9092 \
--create \
--topic weather \
--partitions 1 \
--replication-factor 1
```

---

## Sample Commands

Restart services:

```bash
docker compose restart
```

Stop services:

```bash
docker compose down
```

Remove containers and volumes:

```bash
docker compose down -v
```

---

## Future Enhancements

* Store data in PostgreSQL
* Integrate Apache Airflow for orchestration
* Stream data to AWS S3
* Process data using Apache Spark
* Create real-time dashboards using Grafana
* Add weather forecasting analytics

---

## Author

Sharukh Malik
