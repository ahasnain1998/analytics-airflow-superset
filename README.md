# Self-Hosted Analytics Platform (Airflow + Postgres + Superset)

This project demonstrates an end-to-end, self-hosted analytics stack built using:

- Apache Airflow (ETL orchestration)
- PostgreSQL (analytics warehouse)
- Apache Superset (BI & dashboards)
- Docker & Docker Compose

## Data Pipeline

- CSV logistics data is ingested via Airflow DAGs
- Data is transformed and loaded into Postgres
- Superset connects directly to Postgres for analytics

## Analytics Use Cases

- On-Time Delivery %
- Average Delivery Time
- Late Deliveries by Hub

## How to Run

```bash
docker-compose up -d
