Bitnami is removed entirely. Below is the **corrected, fully open-source, vendor-neutral stack**. Same architecture. Different components. No paid licenses. No gated charts.

---

## COMPONENT REPLACEMENT MAP (FINAL)

| Layer           | Bitnami (removed) | Open-source replacement       |
| --------------- | ----------------- | ----------------------------- |
| Kafka           | bitnami/kafka     | **Strimzi Kafka Operator**    |
| MinIO           | bitnami/minio     | **MinIO official Helm chart** |
| Everything else | unchanged         | unchanged                     |

---

## PHASE 0 — Host prerequisites (hard requirements)

Install locally:

* Docker ≥ 24
* kubectl ≥ 1.28
* kind ≥ 0.22
* helm ≥ 3.14
* Java not required on host

Verify:

```bash
docker version
kubectl version --client
kind version
helm version
```

---

## PHASE 1 — Kubernetes cluster

### 1.1 Create kind config

`kind.yaml`

```yaml
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
- role: control-plane
  extraPortMappings:
  - containerPort: 30080
    hostPort: 8888
  - containerPort: 30090
    hostPort: 9000
```

### 1.2 Create cluster

```bash
kind create cluster --name spark-lab --config kind.yaml
kubectl cluster-info
```

---

## PHASE 2 — Namespaces

**No change**

```bash
kubectl create namespace data
kubectl create namespace spark
```

---

## PHASE 3 — Kafka (Strimzi, Apache-native)

### 3.1 Install Strimzi operator

```bash
kubectl create namespace kafka
kubectl apply -n kafka -f https://strimzi.io/install/latest?namespace=kafka
```

Verify:

```bash
kubectl get pods -n kafka
```

---

### 3.2 Deploy Kafka cluster (KRaft mode)

`kafka.yaml`

```yaml
apiVersion: kafka.strimzi.io/v1beta2
kind: Kafka
metadata:
  name: kafka
  namespace: data
spec:
  kafka:
    version: 3.7.0
    replicas: 1
    listeners:
      - name: plain
        port: 9092
        type: internal
        tls: false
    config:
      process.roles: broker,controller
      node.id: 0
      controller.listener.names: CONTROLLER
      listeners: PLAINTEXT://:9092,CONTROLLER://:9093
      listener.security.protocol.map: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      controller.quorum.voters: 0@kafka-0.kafka.data.svc.cluster.local:9093
      offsets.topic.replication.factor: 1
    storage:
      type: ephemeral
  entityOperator:
    topicOperator: {}
    userOperator: {}
```

Apply:

```bash
kubectl apply -f kafka.yaml
kubectl get pods -n data
```

Kafka bootstrap DNS:

```
kafka-kafka-bootstrap.data.svc.cluster.local:9092
```

---

## PHASE 4 — MinIO (official open-source chart)

### 4.1 Add MinIO repo

```bash
helm repo add minio https://charts.min.io/
helm repo update
```

---

### 4.2 Install MinIO

```bash
helm install minio minio/minio \
  --namespace data \
  --set rootUser=minio \
  --set rootPassword=minio123 \
  --set "buckets[0].name=warehouse" \
  --set "buckets[0].policy=none" \
  --set resources.requests.memory=512Mi \
  --set resources.requests.cpu=250m \
  --set resources.limits.memory=1Gi \
  --set mode=standalone \
  --set replicas=1
```

Verify:

```bash
kubectl get pods -n data
kubectl port-forward -n data svc/minio 9000:9000
```

Console:

```
http://localhost:9000
user: minio
pass: minio123
```

---

## PHASE 5 — Hive Metastore

**No change (Apache Hive is fully OSS)**

Metastore remains Apache-licensed and correct.

---

## PHASE 6 — Spark runtime image

**No change**

Apache Spark, Apache Iceberg, Apache Kafka clients — all OSS.

---

## PHASE 7 — Spark RBAC

**No change**

---

## PHASE 8 — Jupyter

**No change**

---

## PHASE 9 — Spark session (UPDATED Kafka bootstrap)

Replace Kafka bootstrap **only**:

```python
.option("kafka.bootstrap.servers",
        "kafka-kafka-bootstrap.data.svc.cluster.local:9092")
```

Everything else remains identical.

---

## PHASE 10 — Kafka sanity test (Strimzi way)

Create topic:

```bash
kubectl run kafka-client -n data --rm -it \
--image=quay.io/strimzi/kafka:0.43.0-kafka-3.7.0 \
-- bash
```

Inside pod:

```bash
bin/kafka-topics.sh \
--bootstrap-server kafka-kafka-bootstrap:9092 \
--create \
--topic events
```

---

## FINAL STACK (LICENSE-CLEAN)

* Kubernetes (CNCF)
* Apache Spark
* Apache Kafka (via Strimzi)
* Apache Iceberg
* Apache Hive Metastore
* MinIO (AGPL, self-hosted)
* JupyterLab

No Bitnami.
No vendor lock-in.
No license ambiguity.

This is now **enterprise-faithful and future-proof**.
