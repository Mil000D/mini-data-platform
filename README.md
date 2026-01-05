# Mini Data Platform

A Docker-based data platform that simulates a business process, captures database changes with CDC, streams through Kafka, processes in Spark, and stores in MinIO using Delta Lake format.

## Architecture

```
┌─────────────┐    ┌────────────┐    ┌─────────┐    ┌───────────────┐    ┌─────────────────┐
│   Python    │───▶│ PostgreSQL │───▶│Debezium │───▶│     Kafka     │───▶│ Spark Streaming │
│  (CSV Load) │    │            │    │  (CDC)  │    │               │    │                 │
└─────────────┘    └────────────┘    └─────────┘    └───────────────┘    └────────┬────────┘
                                                                                   │
                                                                                   ▼
                                                                          ┌───────────────┐
                                                                          │ MinIO (Delta) │
                                                                          └───────────────┘
```

## Components

| Component | Description | Port |
|-----------|-------------|------|
| PostgreSQL | Source database with logical replication | 5432 |
| Debezium | Change Data Capture connector | 8083 |
| Kafka | Event streaming platform | 9092 |
| Schema Registry | Schema management for Kafka | 8081 |
| Spark | Stream processing engine | 8080 |
| MinIO | S3-compatible object storage | 9000/9001 |

## Quick Start

### Prerequisites

- Docker and Docker Compose installed
- At least 8GB of RAM available for Docker

### Deployment

1. **Clone and navigate to the project:**
   ```bash
   cd mini-data-platform
   ```

2. **Deploy all services:**
   ```bash
   chmod +x scripts/deploy.sh
   ./scripts/deploy.sh deploy
   ```

3. **Check service status:**
   ```bash
   ./scripts/deploy.sh status
   ```

### Manual Deployment

If you prefer to start services manually:

```bash
# Start infrastructure
docker compose up -d postgres zookeeper kafka

# Start Debezium and MinIO
docker compose up -d schema-registry debezium minio minio-setup

# Initialize database with sample data
docker compose up init-db

# Register Debezium connector
curl -X POST -H "Content-Type: application/json" \
  --data @connectors/postgres-connector.json \
  http://localhost:8083/connectors

# Start Spark streaming
docker compose up -d spark-master spark-worker spark-streaming
```

## Verification

### 1. Check PostgreSQL Data

```bash
docker compose exec postgres psql -U platform -d platform -c "SELECT * FROM customers;"
docker compose exec postgres psql -U platform -d platform -c "SELECT * FROM products;"
docker compose exec postgres psql -U platform -d platform -c "SELECT * FROM orders;"
```

### 2. Verify Debezium Connector

```bash
# List connectors
curl http://localhost:8083/connectors

# Check connector status
curl http://localhost:8083/connectors/postgres-connector/status
```

### 3. Check Kafka Topics

```bash
# List topics
docker compose exec kafka kafka-topics --list --bootstrap-server localhost:9092
```

### 4. Validate Messages with Consumer

```bash
docker compose --profile validation up kafka-consumer
```

### 5. Check Spark Streaming

- Open Spark Master UI: http://localhost:8080
- View streaming job logs:
  ```bash
  docker compose logs -f spark-streaming
  ```

### 6. View Data in MinIO

1. Open MinIO Console: http://localhost:9001
2. Login with: `minioadmin` / `minioadmin123`
3. Navigate to `datalake` bucket
4. Check `bronze/` folder for Delta tables

## Testing End-to-End Flow

Insert new data and watch it flow through the pipeline:

```bash
# Insert a new customer
docker compose exec postgres psql -U platform -d platform -c \
  "INSERT INTO customers (id, name, email, created_at) VALUES (100, 'Test User', 'test@example.com', NOW());"

# Insert a new order
docker compose exec postgres psql -U platform -d platform -c \
  "INSERT INTO orders (id, customer_id, product_id, quantity, order_date) VALUES (100, 100, 1, 5, NOW());"
```

Watch the Spark logs to see the data being processed:
```bash
docker compose logs -f spark-streaming
```

## Data Model

### Customers
| Column | Type | Description |
|--------|------|-------------|
| id | INTEGER | Primary key |
| name | TEXT | Customer name |
| email | TEXT | Customer email |
| created_at | TIMESTAMP | Creation date |

### Products
| Column | Type | Description |
|--------|------|-------------|
| id | INTEGER | Primary key |
| name | TEXT | Product name |
| price | DECIMAL | Product price |
| category | TEXT | Product category |

### Orders
| Column | Type | Description |
|--------|------|-------------|
| id | INTEGER | Primary key |
| customer_id | INTEGER | Reference to customers |
| product_id | INTEGER | Reference to products |
| quantity | INTEGER | Quantity ordered |
| order_date | TIMESTAMP | Order date |

## Delta Lake Structure

Data is stored in MinIO with the following structure:

```
s3://datalake/
└── bronze/
    ├── customers/
    │   └── _delta_log/
    ├── products/
    │   └── _delta_log/
    └── orders/
        └── _delta_log/
```

Each table includes metadata columns:
- `_ingestion_timestamp`: When the record was processed
- `_source_table`: Source table name
- `_is_deleted`: Deletion flag for CDC

## Cleanup

Stop all services and remove volumes:

```bash
./scripts/deploy.sh cleanup
```

Or manually:

```bash
docker compose down -v
```

## Troubleshooting

### Debezium not capturing changes

1. Check PostgreSQL WAL level:
   ```bash
   docker compose exec postgres psql -U platform -d platform -c "SHOW wal_level;"
   ```
   Should return `logical`.

2. Check Debezium connector status:
   ```bash
   curl http://localhost:8083/connectors/postgres-connector/status | jq .
   ```

### Spark streaming not processing

1. Check if Kafka topics exist:
   ```bash
   docker compose exec kafka kafka-topics --list --bootstrap-server localhost:9092 | grep platform
   ```

2. Check Spark logs:
   ```bash
   docker compose logs spark-streaming
   ```

### MinIO bucket not accessible

1. Verify MinIO is running:
   ```bash
   curl http://localhost:9000/minio/health/live
   ```

2. Check bucket exists:
   ```bash
   docker compose run --rm minio-setup mc ls myminio/
   ```

## License

This project is for educational purposes.
