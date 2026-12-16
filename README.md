# kafka-operator

A Kubernetes operator for Kafka, built to learn Go, Helm and the operator pattern. It is scaffolded
with [Operator SDK](https://sdk.operatorframework.io/) v1.42.3 and uses controller-runtime.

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
make install                                        # generate and apply the CRD
kubectl apply -f config/samples/kafka-topic-topic1.yaml
make run                                            # run the controller on your machine
```

These commands use your current kubectl context. Check it with `kubectl config current-context`.

After changing `api/v1alpha1/kafkatopic_types.go`, run `make manifests generate` to update the CRD
and generated code. Do not edit `config/crd/bases/` or `zz_generated.deepcopy.go` by hand.

Run the tests with `make test`.

## Layout

| Path | Contents |
| --- | --- |
| `cmd/main.go` | Entry point: creates the manager and registers the controller |
| `api/v1alpha1/` | Go types for `KafkaTopic`; the CRD is generated from them |
| `internal/controller/` | Reconcile logic |
| `internal/kafka/` | Kafka admin client wrapper |
| `config/crd/bases/` | Generated CRD |
| `config/rbac/` | Generated RBAC |
| `config/samples/` | Sample resources |
| `config/default/`, `config/manager/` | Kustomize files to deploy the operator to a cluster |
| `charts/kafka/` | Helm chart for a local Kafka |
| `charts/kafka-operator/` | Helm chart that installs this operator |
| `examples/informer-controller/` | The first, hand-written version using an informer and workqueue |
| `test/e2e/` | Tests against a real cluster |
| `doc/` | [Documentation](doc/README.md) |
