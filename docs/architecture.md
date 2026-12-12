# AtmoSync architecture

```mermaid
flowchart LR
  A[Python IoT Simulator] -->|JSON telemetry| B[Apache Kafka]
  B --> C[Snowflake RAW]
  D[Route + Commodity Price Data] --> C
  C --> E[dbt Staging + Analytics]
  E --> F[Container Risk + Spoilage Arbitrage]
  F --> G[Apache Superset Dashboard]
  F --> H[Future Alerts]
```

Kafka-to-Snowflake ingestion requires a connector or consumer/loader and cloud credentials. It is intentionally described as an integration point rather than represented as already configured.
