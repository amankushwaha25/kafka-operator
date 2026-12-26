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
	"k8s.io/apiserver/pkg/reconcilers"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	myk8sv1alpha1 "github.com/amankushwaha25/kafka-operator/api/v1alpha1"
	"github.com/amankushwaha25/kafka-operator/internal/kafka"
)

type KafkaTopicReconciler struct {
	client.Client
	Scheme *runtime.Scheme 
	Kafka kafka.Admin
}

// +kubebuilder:rbac:groups=myk8s.io,resources=kafkatopics,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=myk8s.io,resources=kafkatopics/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=myk8s.io,resources=kafkatopics/finalizers,verbs=update

func (reconciler *KafkaTopicReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error){

	var topic myk8sv1alpha1.KafkaTopic

	if err:= reconciler.Get(ctx, req.NamespacedName, &topic); err != nil{
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	topicName := topic.Spec.TopicName
	if topicName == ""{
		topicName = topic.Name
	}
	current, err := reconciler.Kafka.GetTopic(ctx, topicName)
	if err != nil {
		return ctrl.Result{}, err
	}
	if current == nil {
		err := reconciler.Kafka.CreateTopic(ctx, kafka.TopicInfo{
			Name: topicName,
			Partitions: topic.Spec.Partitions,
			ReplicationFactor: topic.Spec.ReplicationFactor,
			Config: topic.Spec.Config,
		})
		if err != nil{
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: time.Minute}, nil
	}

	return ctrl.Result{}, nil
}

func (reconciler *KafkaTopicReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
	For(&myk8sv1alpha1.KafkaTopic{}).
	Named("kafkatopic").
	Complete(reconciler)
}