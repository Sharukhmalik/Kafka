#!/bin/bash

# wait-for-kafka.sh

set -e

HOST="$1"
PORT="$2"

echo "Waiting for Kafka at $HOST:$PORT..."

while ! nc -z "$HOST" "$PORT"; do
  sleep 1
done

echo "Kafka is up! Running command: ${@:3}"
exec "${@:3}"

