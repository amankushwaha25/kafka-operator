# k8s-controller

A Kubernetes operator for Kafka, built to learn Go, Helm and the operator pattern.

Today it watches `KafkaTopic` resources and logs their events. The next goal is to create and update
the matching topics in Kafka. See the [roadmap](doc/roadmap.md).

## Install Kafka

```sh
helm upgrade --install kafka charts/kafka -n kafka --create-namespace --wait
```

| Client runs | Bootstrap server |
| --- | --- |
| In the cluster | `kafka.kafka.svc.cluster.local:9092` |
| On your machine | `localhost:30092` |

This is for local development only: one broker, no authentication or encryption.

## Run the controller

```sh
kubectl apply -f config/crd/
kubectl wait --for=condition=Established crd/kafkatopics.myk8s.io
kubectl apply -f config/samples/kafka-topic-topic1.yaml
go run ./cmd
```

These commands use your current kubectl context. Check it with `kubectl config current-context`.

## Layout

| Path | Contents |
| --- | --- |
| `cmd/` | Entry point: setup and startup only |
| `api/v1/` | Go types for the custom resources |
| `internal/controller/` | Workqueue and reconcile logic |
| `internal/kafka/` | Kafka admin client wrapper |
| `config/` | CRDs, RBAC and sample resources |
| `charts/kafka/` | Helm chart for a local Kafka |
| `charts/kafka-operator/` | Helm chart that installs this operator |
| `test/e2e/` | Tests against a real cluster |
| `doc/` | [Documentation](doc/README.md) |
