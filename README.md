# AtmoSync: Micro-Climate Arbitrage Analytics

A starter implementation of the project report's streaming analytics pipeline:
Python IoT simulator → Apache Kafka → Snowflake → dbt → Apache Superset.

## Features
- Generates mock container telemetry (temperature, humidity, vibration)
- Publishes JSON events to Kafka (or prints locally without Kafka)
- Includes Snowflake raw-table SQL and sample CSV pricing/routes
- Includes dbt staging and analytics models
- Provides a Spoilage Arbitrage example KPI and dashboard setup notes

> This is a starter/demo implementation. The spoilage thresholds and KPI formula are illustrative assumptions, not validated commodity-specific science. Replace them with approved business rules before using real shipments.

## Quick start (local simulator)
```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
python src/iot_simulator.py --events 20
```

## Kafka mode
1. Start Kafka and create topic `container-telemetry` (see `docker-compose.yml`).
2. Install dependencies.
3. Run:
```bash
python src/iot_simulator.py --events 100 --kafka --bootstrap-servers localhost:9092
```

## Snowflake and dbt
- Run `sql/snowflake_setup.sql` in your Snowflake worksheet.
- Configure `dbt/profiles.yml.example` as your local `~/.dbt/profiles.yml` and set credentials using environment variables.
- From the `dbt` directory:
```bash
dbt deps
dbt debug
dbt run
dbt test
```
The dbt models expect raw telemetry to be loaded into `ATMO_SYNC.RAW.CONTAINER_TELEMETRY`. Kafka-to-Snowflake ingestion is an integration step; this starter provides schema and pipeline guidance, not an active managed connector.

## Dashboard
Connect Apache Superset to the Snowflake analytics schema and build charts using `ANALYTICS.CONTAINER_RISK`. See `docs/superset_dashboard.md`.

## Project structure
- `src/` Python simulator and Kafka producer
- `sql/` Snowflake setup
- `dbt/` transformations, tests, configuration example
- `data/` sample routes and commodity prices
- `docs/` architecture and dashboard instructions

## GitHub upload
Upload the entire `AtmoSync_GitHub_Project` folder contents to your repository. Do not upload `.venv`, secrets, passwords, or private keys.
