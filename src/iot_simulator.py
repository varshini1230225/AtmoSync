#!/usr/bin/env python3
"""Generate demo container telemetry and optionally publish it to Kafka."""
import argparse
import json
import random
import time
from datetime import datetime, timezone
from uuid import uuid4

COMMODITIES = ["mango", "tomato", "banana", "potato"]

def make_event():
    return {
        "event_id": str(uuid4()),
        "container_id": f"CONT-{random.randint(1001, 1010)}",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "commodity": random.choice(COMMODITIES),
        "temperature": round(random.uniform(4.0, 32.0), 2),
        "humidity": round(random.uniform(35.0, 95.0), 2),
        "vibration": round(random.uniform(0.0, 5.0), 2),
    }

def main():
    parser = argparse.ArgumentParser(description="AtmoSync mock IoT telemetry simulator")
    parser.add_argument("--events", type=int, default=10, help="number of events (0 means endless)")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between events")
    parser.add_argument("--kafka", action="store_true", help="publish to Kafka")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="container-telemetry")
    args = parser.parse_args()

    producer = None
    if args.kafka:
        try:
            from kafka import KafkaProducer
        except ImportError:
            raise SystemExit("Kafka mode needs kafka-python. Run: pip install -r requirements.txt")
        producer = KafkaProducer(
            bootstrap_servers=args.bootstrap_servers,
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        )

    count = 0
    try:
        while args.events == 0 or count < args.events:
            event = make_event()
            if producer:
                producer.send(args.topic, event)
            print(json.dumps(event), flush=True)
            count += 1
            time.sleep(max(args.interval, 0))
    except KeyboardInterrupt:
        pass
    finally:
        if producer:
            producer.flush()
            producer.close()

if __name__ == "__main__":
    main()
