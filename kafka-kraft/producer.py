import json
import time
import requests
from kafka import KafkaProducer
from datetime import datetime

# Kafka broker running in Docker
producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

TOPIC = "weather"

LAT = 28.9931
LON = 77.0151

while True:
    try:
        url = (
            f"https://api.open-meteo.com/v1/forecast"
            f"?latitude={LAT}"
            f"&longitude={LON}"
            f"&current=temperature_2m,relative_humidity_2m,"
            f"pressure_msl,wind_speed_10m"
        )

        response = requests.get(url)
        data = response.json()

        weather = {
            "latitude": LAT,
            "longitude": LON,
            "temperature": data["current"]["temperature_2m"],
            "humidity": data["current"]["relative_humidity_2m"],
            "pressure": data["current"]["pressure_msl"],
            "wind_speed": data["current"]["wind_speed_10m"],
            "timestamp": datetime.now().isoformat()
        }

        producer.send(TOPIC, value=weather)
        producer.flush()

        print("Sent:", weather)

        # Send every 60 seconds
        time.sleep(60)

    except Exception as e:
        print("Error:", e)
        time.sleep(60)



# import time
# import requests
# import json
# from confluent_kafka import Producer
# import socket
# import os

# class ExchangeDataProducer:
#     def __init__(self):
#         self.api_key = "03555c64dd6194958131349f5850feee"
#         self.base = "EUR"
#         self.symbols = 'GBP,JPY'
#         self.BASE_URL = "http://api.exchangeratesapi.io/v1/latest"
#         self.params = {"access_key": self.api_key, "base": self.base, "symbols": self.symbols}
        
#         bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
#         self.topic = "exchange_data_con"

#         self.producer = Producer({
#             'bootstrap.servers': bootstrap_servers,
#             'client.id': socket.gethostname()
#         })

#     def delivery_report(self, err, msg):
#         if err is not None:
#             print(f"Delivery failed: {err}")
#         else:
#             print(f"Message delivered to {msg.topic()} [{msg.partition()}]")

#     def fetch_and_produce(self):
#         response = requests.get(self.BASE_URL, params=self.params)
#         if response.status_code == 200:
#             data = response.json()
#             value = json.dumps(data)
#             self.producer.produce(self.topic, key="exchange_eur", value=value, callback=self.delivery_report)
#             self.producer.flush()
#             print("Produced exchange rate data to Kafka.")
#             return data
#         else:
#             print(f"Error {response.status_code}: {response.text}")
#             return None

# if __name__ == "__main__":
#     producer = ExchangeDataProducer()
#     while True:
#        producer.fetch_and_produce()
#        time.sleep(43200)  # run every 10 seconds

