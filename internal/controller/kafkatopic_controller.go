/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	myk8sv1alpha1 "github.com/amankushwaha25/kafka-operator/api/v1alpha1"
	"github.com/amankushwaha25/kafka-operator/internal/kafka"
)

type KafkaTopicReconciler struct {
	client.Client
	Scheme *runtime.Scheme
	Kafka  kafka.Admin
}

// +kubebuilder:rbac:groups=myk8s.io,resources=kafkatopics,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=myk8s.io,resources=kafkatopics/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=myk8s.io,resources=kafkatopics/finalizers,verbs=update

func (reconciler *KafkaTopicReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var topic myk8sv1alpha1.KafkaTopic

	if err := reconciler.Get(ctx, req.NamespacedName, &topic); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	topicName := topic.Spec.TopicName
	if topicName == "" {
		topicName = topic.Name
	}
	current, err := reconciler.Kafka.GetTopic(ctx, topicName)
	if err != nil {
		return ctrl.Result{}, err
	}
	if current == nil {
		err := reconciler.Kafka.CreateTopic(ctx, kafka.TopicInfo{
			Name:              topicName,
			Partitions:        topic.Spec.Partitions,
			ReplicationFactor: topic.Spec.ReplicationFactor,
			Config:            topic.Spec.Config,
		})
		if err != nil {
			return ctrl.Result{}, err
		}
		log.Info("created topic", "topic", topicName)
		return ctrl.Result{RequeueAfter: time.Minute}, nil
	}

	// Step 2: add partitions if the spec asks for more.
	// Kafka cannot remove partitions, so fewer in the spec is ignored here.
	if topic.Spec.Partitions > current.Partitions {
		if err := reconciler.Kafka.AddPartitions(ctx, topicName, topic.Spec.Partitions); err != nil {
			return ctrl.Result{}, err
		}
		log.Info("added partitions", "topic", topicName, "from", current.Partitions, "to", topic.Spec.Partitions)
	}

	// Step 3: the replication factor cannot be changed with a simple API call,
	// so only report a mismatch.
	if topic.Spec.ReplicationFactor != current.ReplicationFactor {
		log.Info("replication factor differs; not changing it",
			"topic", topicName, "want", topic.Spec.ReplicationFactor, "have", current.ReplicationFactor)
	}

	// Step 4: bring the topic's config in line with spec.config.
	set, remove := diffConfig(topic.Spec.Config, current.Config, topic.Status.ManagedConfigKeys)
	if len(set) > 0 || len(remove) > 0 {
		if err := reconciler.Kafka.UpdateConfig(ctx, topicName, set, remove); err != nil {
			return ctrl.Result{}, err
		}
		log.Info("updated config", "topic", topicName, "set", set, "remove", remove)
	}

	// Check again later: changes made directly in Kafka do not trigger a reconcile.
	return ctrl.Result{RequeueAfter: time.Minute}, nil
}

func (reconciler *KafkaTopicReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&myk8sv1alpha1.KafkaTopic{}).
		Named("kafkatopic").
		Complete(reconciler)
}
