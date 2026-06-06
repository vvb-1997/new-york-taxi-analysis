Target: local, reproducible, production-aligned practice stack: **PySpark + Jupyter + Kafka + Iceberg (Hadoop catalog) + S3 compatible storage (minio)** using Docker Compose. No Bitnami. All Apache-native or community-standard images.

---

## Generate Workspace Context 

```shell
./llm_init/bundle_context.sh llm_init/workspace_context.txt 
```

Copy the `llm_init/workspace_context.txt` in your favorite LLM for context

---

## Architecture (mental model)

* **Jupyter**: interactive PySpark driver
* **Spark**: standalone master + workers
* **Kafka**: single-node KRaft (no Zookeeper)
* **Iceberg**: Hadoop catalog backed by local warehouse (simulates S3/HDFS semantics)
* **Minio**: S3 compatible storage

All containers share a Docker network and mounted volumes.

---

## Directory layout

```
spark-lab/
├── docker-compose.yml
├── spark/
│   ├── Dockerfile
│   └── spark-defaults.conf
├── notebooks/
│   └── iceberg_kafka_demo.ipynb
├── warehouse/          # Iceberg tables
└── data/               # test data / checkpoints
|__ minio-data/
```

---

## Spark image (PySpark + Iceberg + Kafka)

### `spark/Dockerfile`

```dockerfile
FROM apache/spark:3.5.1

USER root

# Python + Jupyter
RUN apt-get update && \
    apt-get install -y python3-pip && \
    pip3 install --no-cache-dir pyspark jupyterlab kafka-python

# Iceberg + Kafka jars
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.5.2/iceberg-spark-runtime-3.5_2.12-1.5.2.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.7.0/kafka-clients-3.7.0.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar /opt/spark/jars/

# Hadoop AWS + AWS SDK
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/spark/jars/

RUN chmod 644 /opt/spark/jars/*.jar

USER spark
```

---

## Spark config (Iceberg enabled)

### `spark/spark-defaults.conf`

```properties
spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions

spark.sql.shuffle.partitions=4
spark.driver.memory=2g
spark.executor.memory=2g

# Iceberg catalog on S3 (MinIO)
spark.sql.catalog.local=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.local.type=hadoop
spark.sql.catalog.local.warehouse=s3a://lakehouse/warehouse

# S3A config
spark.hadoop.fs.s3a.endpoint=http://minio:9000
spark.hadoop.fs.s3a.access.key=minioadmin
spark.hadoop.fs.s3a.secret.key=minioadmin
spark.hadoop.fs.s3a.path.style.access=true
spark.hadoop.fs.s3a.connection.ssl.enabled=false

# Stability
spark.hadoop.fs.s3a.impl=org.apache.hadoop.fs.s3a.S3AFileSystem
spark.sql.shuffle.partitions=4
```

---

## Docker Compose

### `docker-compose.yml`

```yaml
services:
  spark-master:
    build: ./spark
    container_name: spark-master
    command: >
      bash -c "
      /opt/spark/bin/spark-class org.apache.spark.deploy.master.Master"
    ports:
      - "7077:7077"
      - "8080:8080"
      - "4040:4040"
    volumes:
      - ./warehouse:/warehouse
      - ./data:/data
      - ./spark/spark-defaults.conf:/opt/spark/conf/spark-defaults.conf
    networks: [sparknet]

  spark-worker:
    build: ./spark
    depends_on: [spark-master]
    command: >
      bash -c "
      /opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker
      spark://spark-master:7077"
    ports:
      - "8081:8081"
    volumes:
      - ./warehouse:/warehouse
      - ./data:/data
    networks: [sparknet]

  jupyter:
    build: ./spark
    container_name: jupyter
    working_dir: /home/spark/notebooks
    command: >
      bash -c "
      mkdir -p /tmp/jupyter/runtime /tmp/jupyter/data &&
      jupyter lab --ip=0.0.0.0 --no-browser --allow-root --IdentityProvider.token=spark_password"
    ports:
      - "8888:8888"
    volumes:
      - ./notebooks:/home/spark/notebooks
      - ./warehouse:/warehouse
      - ./data:/data
      - ./spark/spark-defaults.conf:/opt/spark/conf/spark-defaults.conf
      - ./jupyter_config:/tmp/.jupyter
    environment:
      - PYSPARK_MASTER=spark://spark-master:7077
      - HOME=/tmp
      - JUPYTER_RUNTIME_DIR=/tmp/jupyter/runtime
      - JUPYTER_DATA_DIR=/tmp/jupyter/data
    networks: [sparknet]

  kafka:
    image: apache/kafka:3.7.0
    container_name: kafka
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_LOG_DIRS: /var/lib/kafka/data
    networks: [sparknet]

  minio:
    image: minio/minio:latest
    container_name: minio
    command: server /data --console-address ":9001"
    ports:
      - "9000:9000"
      - "9001:9001"
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: minioadmin
    volumes:
      - ./minio-data:/data
    networks: [sparknet]

networks:
  sparknet:
    driver: bridge
```

---

## Bring it up

```bash
docker compose build
docker compose up -d
```

Access:

* Spark UI: `http://localhost:8080`
* Jupyter: `http://localhost:8888`

---

## PySpark session template (Jupyter)

```python
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("IcebergKafkaLab")
    .master("spark://spark-master:7077")
    .getOrCreate()
)
```

---

## Iceberg sanity check

```python
spark.sql("CREATE DATABASE IF NOT EXISTS local.db")
spark.sql("""
CREATE TABLE IF NOT EXISTS local.db.events (
  id INT,
  data STRING
) USING iceberg
""")

spark.sql("INSERT INTO local.db.events VALUES (1, 'ok')")
spark.sql("SELECT * FROM local.db.events").show()
```

---

## Setup Kafka 

### 1. Create the topic explicitly inside the Kafka container

```bash
docker exec -it kafka bash
```

```bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create \
  --topic events \
  --partitions 1 \
  --replication-factor 1
```

Verify:

```bash
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --list
```

If `events` is not listed, Spark will **never** succeed.

## Kafka → Spark streaming → Iceberg (core exercise)

```python
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

schema = StructType([
    StructField("id", IntegerType()),
    StructField("data", StringType())
])

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "events")
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)

parsed = (
    raw
    .select(from_json(col("value").cast("string"), schema).alias("r"))
    .select("r.*")
)

(
    parsed.writeStream
    .format("iceberg")
    .option("checkpointLocation", "/data/checkpoints/events")
    .toTable("local.db.events")
)
```

---

## 2. Produce at least one message (forces metadata propagation)

```bash
/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka:9092 \
  --topic events
```

Type:

```
{"id":1,"data":"hello"}
```

Exit with `Ctrl+D`.

## Setup Minio

MinIO endpoints:

* S3 API → `http://minio:9000`
* Console → `http://localhost:9001`

---

## 1. Create buckets (one-time)

Exec into MinIO container:

```bash
docker exec -it minio sh
```

```bash
mc alias set local http://localhost:9000 minioadmin minioadmin
mc mb local/lakehouse
mc mb local/raw
```

Buckets:

* `raw` → bronze parquet
* `lakehouse` → Iceberg warehouse

---

## 2. Validate Spark ↔ MinIO connectivity

In Jupyter:

```python
spark.range(10).write.mode("overwrite").parquet("s3a://raw/test/")
spark.read.parquet("s3a://raw/test/").count()
```

If this fails, stop. Do not proceed.

---

## 3. Store NYC Taxi raw data in MinIO (Bronze)

```python
raw_df = spark.read.parquet("/data/nyc_taxi/raw/")
raw_df.write.mode("overwrite").parquet("s3a://raw/nyc_taxi/")
```

Raw data is now durable and externalized.

---

## 4. Iceberg tables on MinIO (Silver)

Create database:

```sql
CREATE DATABASE IF NOT EXISTS local.analytics;
```

Create table (unchanged):

```sql
CREATE TABLE IF NOT EXISTS local.analytics.nyc_taxi_trips (
  pickup_date DATE,
  PULocationID INT,
  DOLocationID INT,
  passenger_count INT,
  trip_distance DOUBLE,
  trip_duration_min DOUBLE,
  total_amount DOUBLE,
  revenue_per_mile DOUBLE
)
USING iceberg
PARTITIONED BY (pickup_date);
```

Iceberg will now write to:

```
s3a://lakehouse/warehouse/analytics/nyc_taxi_trips/
```

## Dremio Setup

### 1. Create Data Directory
Dremio requires a persistence volume. Create the folder in your project root:

```bash
mkdir dremio-data
```

### 2. Setup Dremio UI (Post-Startup)

Dremio requires manual configuration via the UI to connect to MinIO once the container is running.

1.  **Start the stack:**
    ```bash
    docker-compose up -d
    ```
2.  **Wait for startup:** It usually takes 1-2 minutes.
3.  **Access the UI:** Go to [http://localhost:9047](http://localhost:9047).
4.  **Create Admin Account:** Follow the prompts to create your admin user.
5.  **Add MinIO as a Source:**
    *   Click the **"Add Source"** (+) button (bottom left) or "Add Source" on the home screen.
    *   Select **Amazon S3**.
    *   **Name:** `MinioLakehouse` (or whatever you prefer).
    *   **General Tab:**
        *   **AWS Access Key:** `minioadmin`
        *   **AWS Secret Key:** `minioadmin`
        *   **Encrypt connection:** **Uncheck** this (MinIO is running on HTTP).
    *   **Advanced Options Tab:**
        *   Check **Enable compatibility mode**.
        *   **Connection Properties:**
            *   Name: `fs.s3a.endpoint` | Value: `minio:9000`
            *   Name: `fs.s3a.path.style.access` | Value: `true`
    *   Click **Save**.

### 3. How to Read Your Iceberg Data in Dremio

Since your Spark configuration uses `type=hadoop` (Filesystem based Iceberg catalog):
`spark.sql.catalog.local.type=hadoop`

1.  In Dremio, open the `MinioLakehouse` source you just created.
2.  Navigate to the bucket `lakehouse` -> `warehouse`.
3.  You should see your table folders here.
4.  **Promote the Table:**
    *   Click on a table folder (e.g., `user_events`).
    *   Dremio usually auto-detects the format. Because it is Iceberg on Hadoop Catalog, Dremio should see the Iceberg metadata.
    *   If it shows as a folder, click the "Format Directory" icon (folder with a gear).
    *   Select **Iceberg**.
    *   Click Save.
5.  You can now run full SQL queries on your Iceberg data created by Spark.

---

## 5. End-to-end flow (correct mental model)

```
Parquet (local ingest)
        ↓
s3a://raw/nyc_taxi/          ← bronze
        ↓
Spark transformations
        ↓
Iceberg tables
        ↓
s3a://lakehouse/warehouse/  ← silver/gold
```

Spark containers are now **stateless**.

---

## 6. Why this matters (non-theoretical)

* Containers can die → data survives
* Enables scale-out Spark
* Matches AWS S3 / ADLS / GCS behavior
* Iceberg snapshot metadata now durable
* You can replay, time-travel, compact safely

This is no longer a lab.
This is a **real lakehouse topology**.

---

## What this setup trains

* Spark driver/executor separation
* Iceberg catalog semantics (metadata, snapshots)
* Kafka structured streaming
* Real jar dependency management
* Containerized Spark networking

This is the minimum serious lab. Anything simpler is toy-level.
