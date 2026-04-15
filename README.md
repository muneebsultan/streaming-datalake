# streaming-datalake

Local reference stack for **event streaming**, **object storage**, and **batch-style transforms**—Kafka (KRaft) on Confluent Platform, MinIO as an S3-compatible lake store, Spark and Flink for processing, and optional Cassandra. Python examples read **Parquet** from a **bronze** bucket and write **JSON** into a downstream bucket (NYC taxi–style sample layout).

This repository is intended for **development and learning**. Harden networking, secrets, and images before any production deployment.

---

## What is in the box

| Area | Technology | Role |
|------|------------|------|
| Streaming | Apache Kafka (Confluent `cp-server`, KRaft) | Durable log for real-time pipelines |
| Ops UI | Confluent Control Center | Cluster visibility (enterprise image; license terms apply) |
| Object store | MinIO | S3-compatible **bronze** / curated buckets |
| Batch | Apache Spark (Bitnami) | Distributed transforms; `jobs/` mounted into workers |
| Stream processing | Apache Flink | Job manager + task manager |
| Wide-column store | Apache Cassandra | Example sink / side store |

```mermaid
flowchart LR
  subgraph ingest["Ingestion"]
    P[Producers / Spark jobs]
  end
  subgraph kafka["Kafka"]
    B1[broker1]
    B2[broker2]
  end
  subgraph lake["Lake store"]
    M[MinIO]
  end
  subgraph compute["Compute"]
    S[Spark]
    F[Flink]
  end
  P --> kafka
  kafka --> compute
  compute --> M
  M --> P
```

---

## Prerequisites

- **Docker Desktop** (or Docker Engine + Compose v2) with enough RAM for Kafka, Control Center, Spark, Flink, and Cassandra (roughly **8 GB+** recommended).
- **Python 3.10+** (for the example scripts on the host).
- Optional: **Java 11+** if you extend Spark/Flink jobs beyond what the images provide.

---

## Quick start

### 1. Start the stack

From the repository root:

```bash
docker compose up -d
```

Wait until brokers and MinIO are healthy. The `mc-init` service creates the **`bronze`** bucket on MinIO after startup.

### 2. Create the curated bucket (required by the Python examples)

The sample producers write to **`nyc-taxis-records`**, which is not created by Compose. Run a one-off `mc` container on the **same Compose network** as MinIO.

Compose names the network `<project>_codewithGustavo`, where `<project>` defaults to the **directory name** that holds `docker-compose.yml` (override with `COMPOSE_PROJECT_NAME`). List networks to confirm:

```bash
docker network ls | findstr codewithGustavo
```

Then create the bucket (replace `YOUR_PROJECT`):

```bash
docker run --rm --network YOUR_PROJECT_codewithGustavo minio/mc sh -c "
  mc alias set local http://minio:9000 minioadmin minioadmin &&
  mc mb -p local/nyc-taxis-records
"
```

**PowerShell** (derive project from the current folder name):

```powershell
$net = "$(Split-Path (Get-Location) -Leaf)_codewithGustavo"
docker run --rm --network $net minio/mc sh -c "mc alias set local http://minio:9000 minioadmin minioadmin && mc mb -p local/nyc-taxis-records"
```

### 3. Align MinIO credentials in Python

`docker-compose.yml` sets:

- `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD`: **`minioadmin`** / **`minioadmin`**

Ensure `minio_config.py` (or your own env-based config) uses the same values you run in Docker. **Do not commit real access keys**; prefer environment variables or a local untracked file.

### 4. Install Python dependencies (examples)

There is no checked-in `requirements.txt`; for the current scripts you typically need:

```bash
pip install minio pandas pyspark
```

For a future Kafka consumer based on `kafka-python`:

```bash
pip install kafka-python
```

---

## Service endpoints

| Service | URL / host:port | Notes |
|---------|------------------|--------|
| Kafka (external) | `localhost:9092`, `localhost:9093` | Two brokers; clients on the host use these ports |
| Control Center | http://localhost:9021 | Health: `/health` |
| MinIO S3 API | http://localhost:9000 | S3-compatible endpoint |
| MinIO Console | http://localhost:9001 | Web UI |
| Spark Master UI | http://localhost:9090 | Bitnami maps UI to host `9090` |
| Flink Web UI | http://localhost:8081 | |
| Cassandra CQL | `localhost:9042` | Cluster name `KafkaFlinkCluster` |

Internal Docker DNS names (`broker1`, `broker2`, `minio`, `spark-master`, etc.) are valid **only** from containers attached to the Compose network **`codewithGustavo`**.

---

## Repository layout

| Path | Purpose |
|------|---------|
| `docker-compose.yml` | Full local stack definition |
| `minio_config.py` | MinIO access key / secret used by the Python examples |
| `producer_with_pandas.py` | List objects in `bronze`, read Parquet via pre-signed URL, write JSON to `nyc-taxis-records` |
| `producer_with_spark.py` | Same idea using Spark + S3A; see caveat below |
| `consumer.py` | Placeholder / commented Kafka consumer—extend as needed |

Place Spark job JARs or scripts under **`jobs/`** (mounted at `/opt/bitnami/spark/jobs` in Spark containers).

---

## Data layout (examples)

- **Bucket `bronze`**: raw or landing objects. The scripts filter names containing **`nyc_taxis_files`** and expect **Parquet** with columns such as `VendorID` and `tpep_pickup_datetime`.
- **Bucket `nyc-taxis-records`**: JSON objects under prefix `nyc_taxis_records/`, one file per row in the sample logic.

Upload sample Parquet under a path that includes `nyc_taxis_files` in the object key, then run a producer.

---

## Running the producers

**Pandas path** (runs on host; talks to `localhost:9000`):

```bash
python producer_with_pandas.py
```

**Spark path** (also uses `localhost:9000` for the MinIO SDK; Spark reads via **S3A**):

```bash
python producer_with_spark.py
```

### Spark + MinIO caveat

`producer_with_spark.py` sets `spark.hadoop.fs.s3a.endpoint` to a **fixed IP** in code. Docker assigns dynamic IPs, so that address may not match your machine. Point it at a stable value for your setup, for example:

- The MinIO container’s current IP on the Compose network, or  
- A hostname reachable from where Spark runs (often more reliable if you run Spark inside the same Compose network).

After fixing the endpoint, keep **access key**, **secret key**, and **path style access** consistent with MinIO.

---

## Stopping and cleaning

```bash
docker compose down
```

To remove volumes as well (wipes Kafka and MinIO data inside named volumes, if you add them later):

```bash
docker compose down -v
```

---

## Security and production notes

- Replace **PLAINTEXT** Kafka listeners and default MinIO credentials before any shared or production environment.
- Confluent **Control Center** and **cp-server** images are subject to Confluent’s license; verify terms for your use case.
- Pin image **tags** (avoid bare `:latest`) for reproducible builds.
- Prefer **secrets** (Docker secrets, vault, or CI variables) over keys in Git-tracked files.

---

## Current limitations

- `consumer.py` does not yet implement an active Kafka consumer.
- No single `requirements.txt` or lockfile; add one when you freeze dependencies for your team.
- Spark S3A endpoint in `producer_with_spark.py` should be parameterized (env or config file).

---

## License

Add a `LICENSE` file when you publish this repository. Third-party components (Confluent, Bitnami, MinIO, Apache projects) remain under their respective licenses.
