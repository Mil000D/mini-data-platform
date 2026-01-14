# Mini Data Platform - Verification Instructions

This guide provides step-by-step instructions to verify that each component of the Mini Data Platform is working correctly. It corresponds to the Semester Project tasks.

## Prerequisites

- **Docker & Docker Compose** installed.
- Terminal access to the project directory.

## Step 0: Deployment

Before verifying individual tasks, deploy the entire platform using the provided automation script.

```bash
./scripts/deploy.sh deploy
```

Wait for the script to complete. It will:
1. Build all images.
2. Start core services (Postgres, Kafka, Zookeeper).
3. Initialize the database with data.
4. Set up Debezium for CDC.
5. Start Spark and MinIO services.

---

## Task 1: Verify Business Process Simulation (Data Ingestion)

**Goal:** Confirm that the Python script read the CSV files and inserted data into PostgreSQL.

### 1. Check Initialization Logs
Verify that the `init-db` container ran successfully.

```bash
docker compose logs init-db
```
**Expected Output:** Should show "Data ingestion completed successfully!" and "Inserted X rows into: ...".

### 2. Verify Data in PostgreSQL
Connect to the Postgres container and count the rows in the created tables.

```bash
docker exec -it postgres psql -U platform -d platform -c "SELECT count(*) FROM customers;"
docker exec -it postgres psql -U platform -d platform -c "SELECT count(*) FROM products;"
docker exec -it postgres psql -U platform -d platform -c "SELECT count(*) FROM orders;"
```
**Expected Output:** You should see non-zero counts for each table (e.g., matching the number of rows in your CSV files).

---

## Task 2: Verify Debezium & CDC

**Goal:** Confirm Debezium is running, monitoring PostgreSQL, and sending events relative to DB changes.

### 1. Check Connector Status
Verify that the `postgres-connector` is registered and `RUNNING`.

```bash
curl -s http://localhost:8083/connectors/postgres-connector/status | python3 -m json.tool
```
**Expected Output:** Both `connector` and `tasks` state should be `"RUNNING"`.

### 2. Verify Logical Replication
Check that the replication slot is active in PostgreSQL.

```bash
docker exec -it postgres psql -U platform -d platform -c "SELECT slot_name, plugin, active FROM pg_replication_slots;"
```
**Expected Output:** Should show `debezium_slot` with `active = t`.

---

## Task 3: Verify Kafka & Streaming

**Goal:** Confirm that CDC events are landing in Kafka topics in JSON format.

### 1. List Kafka Topics
Verify that Debezium has created topics for your tables (`platform.public.*`).

```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list
```
**Expected Output:** Should list:
- `platform.public.customers`
- `platform.public.products`
- `platform.public.orders`

### 2. Validate Messages
Run the validation consumer script to read and decode JSON messages from the topics.

```bash
docker compose --profile validation up kafka-consumer
```
**Expected Output:** The logs should print decoded JSON messages representing the rows in your database.

---

## Task 4: Verify Spark Processing

**Goal:** Confirm Spark Streaming is reading from Kafka and processing data.

### 1. Check Spark UI (Optional)
Open your browser to [http://localhost:8080](http://localhost:8080).
**Expected Output:** You should see a running application named `CDC-Stream-Processor` or similar, with "Running" drivers/executors.

### 2. Check Spark Driver Logs
Check the logs of the streaming job to ensure it's processing batches.

```bash
docker compose logs -f spark-streaming
```
**Expected Output:** Look for:
- `Starting stream for table: customers`
- `Stream started for: customers`
- `Batch: 0` (or higher)
- No error messages (stack traces).

---

## Task 5: Verify MinIO Storage (Delta Lake)

**Goal:** Confirm that Spark has written processed data to MinIO.

### 1. Check MinIO Console
1. Open [http://localhost:9001](http://localhost:9001) in your browser.
2. Login with `minioadmin` / `minioadmin` (or user/pass from `.env` if changed).
3. Navigate to the **Object Browser**.
4. Click on the `datalake` bucket (or `mini-data-platform` depending on your env).

**Expected Output:** You should see a `bronze` folder. Inside `bronze`, you should see folders for `customers`, `products`, `orders`. Inside those, `_delta_log` and parquet files.

### 2. Verify via CLI (Alternative)
You can list the files directly using the `mc` tool inside the setup container.

```bash
docker compose exec minio-setup mc ls --recursive myminio/datalake
```
**Expected Output:** A list of files under `bronze/customers/...`, `bronze/products/...`, etc.

---

## Task 6: Automation & Cleanup

**Goal:** Ensure the platform can be managed easily.

### 1. Check Overall Status
```bash
./scripts/deploy.sh status
```

### 2. Cleanup
To stop all services and remove data (reset the environment), run:

```bash
./scripts/deploy.sh cleanup
```
