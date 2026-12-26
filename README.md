# kafka-operator

A Kubernetes operator for Kafka, built to learn Go, Helm and the operator pattern. It is scaffolded
with [Operator SDK](https://sdk.operatorframework.io/) v1.42.3 and uses controller-runtime.

Today it watches `KafkaTopic` resources and creates the matching topics in Kafka, adds partitions
and keeps topic configs in line with the spec. Status updates and deletion are next. See the
[roadmap](doc/roadmap.md).

## How it works

### Components

```mermaid
flowchart LR
    user(["kubectl apply<br/>KafkaTopic YAML"])

    subgraph k8s["Kubernetes cluster"]
        api[("API server<br/>KafkaTopic CRD")]
        subgraph op["Operator process: cmd/main.go"]
            mgr["Manager<br/>watches + workqueue"]
            rec["KafkaTopicReconciler<br/>internal/controller"]
            diff["diffConfig<br/>topic_diff.go"]
            admin{{"kafka.Admin interface<br/>kafka_admin.go"}}
            franz["FranzAdmin<br/>franz_admin.go"]
        end
        kafka[("Kafka broker<br/>charts/kafka, KRaft")]
    end

    fake["FakeAdmin<br/>fake_admin.go<br/>tests only"]

    user --> api
    api -- "watch events" --> mgr
    mgr -- "Reconcile(namespace/name)" --> rec
    rec -- "read spec, write status" --> api
    rec --> diff
    rec --> admin
    admin -. "production" .-> franz
    admin -. "tests" .-> fake
    franz -- "Kafka Admin API" --> kafka
```

### Reconcile flow

Yellow steps are not built yet.

```mermaid
flowchart TD
    start(["Reconcile called<br/>by an event or the 1-minute requeue"]) --> get["Get KafkaTopic from the API server"]
    get -- "NotFound" --> stop(["return: nothing to do"])
    get --> del{"Being deleted?<br/>(finalizer)"}

    del -- "yes" --> policy{"deletionPolicy"}
    policy -- "Delete" --> kdel["Kafka.DeleteTopic"]
    policy -- "Retain" --> keep["Leave the topic in Kafka"]
    kdel --> rmfin["Remove the finalizer"]
    keep --> rmfin
    rmfin --> stop

    del -- "no" --> addfin["Add the finalizer if missing"]
    addfin --> name["topicName = spec.topicName or metadata.name"]
    name --> cur["Kafka.GetTopic"]
    cur -- "error" --> retry(["return err: retry with backoff"])
    cur -- "nil" --> create["Kafka.CreateTopic from the spec"]
    create --> status

    cur -- "exists" --> parts{"spec.partitions greater<br/>than current?"}
    parts -- "yes" --> addp["Kafka.AddPartitions"]
    parts -- "no" --> rf
    addp --> rf{"replicationFactor<br/>differs?"}
    rf -- "yes" --> warn["Log the mismatch<br/>(later: status condition)"]
    rf -- "no" --> cfg
    warn --> cfg["diffConfig:<br/>spec vs Kafka vs managedConfigKeys"]
    cfg -- "changes" --> upd["Kafka.UpdateConfig set / remove"]
    cfg -- "no changes" --> status
    upd --> status["Update status:<br/>observedGeneration, managedConfigKeys,<br/>Ready condition"]
    status --> requeue(["return RequeueAfter: 1 minute"])

    classDef todo fill:#fff3cd,stroke:#d4a72c,color:#000
    class del,policy,kdel,keep,rmfin,addfin,warn,status todo
```

The 1-minute requeue exists because changes made directly in Kafka do not create Kubernetes events.
Without it, a config changed outside Kubernetes would stay wrong until the `KafkaTopic` is edited.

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
