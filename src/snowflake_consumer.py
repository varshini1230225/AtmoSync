
import os
import json
from datetime import datetime, timezone

from kafka import KafkaConsumer
import snowflake.connector


# Load environment variables from the project-root .env file
def load_env():
    env_path = os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        ".env"
    )

    with open(env_path, "r", encoding="utf-8-sig") as file:
        for line in file:
            line = line.strip()

            if not line or line.startswith("#") or "=" not in line:
                continue

            key, value = line.split("=", 1)
            value = value.strip().strip('"').strip("'")
            os.environ.setdefault(key.strip(), value)


load_env()

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
)
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "container-telemetry")

# Snowflake connection
connection = snowflake.connector.connect(
    account=os.getenv("SNOWFLAKE_ACCOUNT"),
    user=os.getenv("SNOWFLAKE_USER"),
    password=os.getenv("SNOWFLAKE_PASSWORD"),
    role=os.getenv("SNOWFLAKE_ROLE", "SYSADMIN"),
    warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
    database="ATMO_SYNC",
    schema="RAW"
)

print("Connected to Snowflake successfully!")

# Kafka consumer
consumer = KafkaConsumer(
    KAFKA_TOPIC,
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_deserializer=lambda message: json.loads(message.decode("utf-8")),
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    group_id="atmosync-snowflake-consumer"
)

print("Connected to Kafka successfully!")
print("Waiting for telemetry events...")

insert_sql = """
INSERT INTO CONTAINER_TELEMETRY (
    EVENT_ID,
    CONTAINER_ID,
    EVENT_TIMESTAMP,
    COMMODITY,
    TEMPERATURE,
    HUMIDITY,
    VIBRATION
)
VALUES (%s, %s, %s, %s, %s, %s, %s)
"""

cursor = connection.cursor()

try:
    for message in consumer:
        event = message.value

        try:
            event_timestamp = datetime.fromisoformat(
                event["timestamp"].replace("Z", "+00:00")
            )

            if event_timestamp.tzinfo is None:
                event_timestamp = event_timestamp.replace(
                    tzinfo=timezone.utc
                )

            cursor.execute(
                insert_sql,
                (
                    event["event_id"],
                    event["container_id"],
                    event_timestamp,
                    event["commodity"],
                    event["temperature"],
                    event["humidity"],
                    event["vibration"]
                )
            )

            # Commit Snowflake insert before committing Kafka offset
            connection.commit()
            consumer.commit()

            print(
                f"Inserted event: {event['event_id']} "
                f"| Container: {event['container_id']}"
            )

        except Exception as error:
            connection.rollback()
            print("Error processing event:", error)

except KeyboardInterrupt:
    print("\nConsumer stopped by user.")

finally:
    cursor.close()
    consumer.close()
    connection.close()
    print("Kafka and Snowflake connections closed.")
