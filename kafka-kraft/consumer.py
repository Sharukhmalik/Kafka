# import json
# import os
# import time
# from confluent_kafka import Consumer, KafkaError

# OUTPUT_DIR = "/data"
# FILENAME = "exchange_data_con.json"
# FILEPATH = os.path.join(OUTPUT_DIR, FILENAME)

# def load_existing_data():
#     if os.path.exists(FILEPATH):
#         with open(FILEPATH, 'r') as f:
#             try:
#                 return json.load(f)
#             except json.JSONDecodeError:
#                 # File exists but empty or corrupted; start fresh
#                 return []
#     else:
#         return []

# def save_data(data):
#     with open(FILEPATH, 'w') as f:
#         json.dump(data, f, indent=2)

# def main():
#     conf = {
#         'bootstrap.servers': 'kafka:9092',
#         'group.id': 'my-python-group',
#         'auto.offset.reset': 'earliest'
#     }

#     consumer = Consumer(conf)
#     topic = "exchange_data_con"
#     consumer.subscribe([topic])

#     print(f"Consuming messages from topic: {topic}")

#     try:
#         # Load any previously saved messages
#         all_messages = load_existing_data()

#         while True:
#             msg = consumer.poll(10.0)

#             if msg is None:
#                 continue

#             if msg.error():
#                 if msg.error().code() == KafkaError._PARTITION_EOF:
#                     continue
#                 else:
#                     print(f"Consumer error: {msg.error()}")
#                     break

#             key = msg.key().decode('utf-8') if msg.key() else "no_key"
#             value = json.loads(msg.value().decode('utf-8'))

#             # Append new message as dict with key and value
#             all_messages.append({"key": key, "value": value})

#             # Save updated list to file
#             save_data(all_messages)

#             print(f"Appended message with key '{key}' to {FILEPATH}")

#     except KeyboardInterrupt:
#         print("Consumer interrupted by user")

#     finally:
#         consumer.close()


# if __name__ == "__main__":
#     main()
import json
import os
from kafka import KafkaConsumer

OUTPUT_FILE = "/data/weather_data.json"

os.makedirs(os.path.dirname(OUTPUT_FILE), exist_ok=True)

consumer = KafkaConsumer(
    "weather",
    bootstrap_servers="kafka:9092",
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

for msg in consumer:
    data = msg.value

    with open(OUTPUT_FILE, "a") as f:
        f.write(json.dumps(data) + "\n")

    print("Written to file:", data)