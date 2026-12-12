# Apache Superset dashboard guide

Connect Superset to Snowflake using your configured Snowflake SQLAlchemy connection.

Use `ATMO_SYNC.ANALYTICS.CONTAINER_RISK` and `ATMO_SYNC.ANALYTICS.SPOILAGE_ARBITRAGE` (dbt's generated schema may vary by profile/configuration) as datasets.

Suggested dashboard charts:
1. KPI: number of containers by risk level
2. Table: container ID, commodity, last reading, temperature, humidity, vibration, risk score
3. Time-series: temperature and humidity by container
4. Bar chart: count of containers by risk level
5. Table: destination, distance, ETA, price and action flag
6. Filters: commodity, container ID, risk level, destination

Configure alerts only after verifying thresholds, data freshness and KPI definitions.
