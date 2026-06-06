FROM apache/airflow:2.9.1-python3.10

USER root

# 1. Install OpenJDK (Required for PySpark Driver) and utilities
RUN apt-get update && \
    apt-get install -y openjdk-17-jre-headless procps && \
    apt-get clean

# 2. Setup Spark/Iceberg JARs (Must match spark/Dockerfile)
# We create a specific folder for jars
ENV SPARK_HOME=/opt/spark
RUN mkdir -p ${SPARK_HOME}/jars

# Download same JARs as Spark Node
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.5.2/iceberg-spark-runtime-3.5_2.12-1.5.2.jar ${SPARK_HOME}/jars/
ADD https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.1/spark-sql-kafka-0-10_2.12-3.5.1.jar ${SPARK_HOME}/jars/
ADD https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.7.0/kafka-clients-3.7.0.jar ${SPARK_HOME}/jars/
ADD https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar ${SPARK_HOME}/jars/
ADD https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.1/spark-token-provider-kafka-0-10_2.12-3.5.1.jar ${SPARK_HOME}/jars/
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar ${SPARK_HOME}/jars/
ADD https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar ${SPARK_HOME}/jars/

RUN chmod 644 ${SPARK_HOME}/jars/*.jar

USER airflow

# 3. Install Python dependencies
# papermill: to run notebooks
# pyspark: to act as driver
# apache-airflow-providers-papermill: the operator

# We changed papermill[all] -> papermill (since we are using local volumes/minio, not GCS/Azure)
# papermill vs papermill[all]: The [all] tag installs gcsfs (Google Cloud Storage) and azure-storage-blob. These often conflict with the versions of google-api-core pre-installed in the Airflow image. By removing [all], you remove the conflict entirely.
# Constraints File: The --constraint flag points to a file managed by the Airflow team. It contains a list of thousands of python package versions known to work perfectly with Airflow 2.9.1. pip will simply pick those versions instead of calculating them for 10 minutes.
RUN pip install --no-cache-dir \
    "pyspark==3.5.1" \
    "kafka-python" \
    "pandas" \
    "papermill" \
    "apache-airflow-providers-papermill" \
    "apache-airflow-providers-apache-spark" \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.9.1/constraints-3.10.txt"