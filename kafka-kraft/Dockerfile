FROM python:3.10-slim

WORKDIR /app

RUN apt-get update && apt-get install -y netcat-openbsd && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir kafka-python requests

COPY . .

RUN chmod +x wait-for-kafka.sh

CMD ["python", "producer.py"]