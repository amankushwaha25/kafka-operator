package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/homedir"

	"k8s-controller/models"
)

func main() {
	var kubeconfig string
	if home := homedir.HomeDir(); home != "" {
		kubeconfig = filepath.Join(home, ".kube", "config")
	}

	config, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		fmt.Println("falling back to in-cluster config")
		config, err = rest.InClusterConfig()
		if err != nil {
			panic(err.Error())
		}
	}

	dynClient, err := dynamic.NewForConfig(config)
	if err != nil {
		panic(err.Error())
	}

	kafkaTopics := schema.GroupVersionResource{Group: "myk8s.io", Version: "v1alpha1", Resource: "kafkatopics"}

	informer := cache.NewSharedIndexInformer(
		&cache.ListWatch{
			ListFunc: func(options metav1.ListOptions) (runtime.Object, error) {
				return dynClient.Resource(kafkaTopics).Namespace("").List(context.TODO(), options)
			},
			WatchFunc: func(options metav1.ListOptions) (watch.Interface, error) {
				return dynClient.Resource(kafkaTopics).Namespace("").Watch(context.TODO(), options)
			},
		},
		&unstructured.Unstructured{},
		0,
		cache.Indexers{},
	)

	informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			printTopic("ADD", obj)
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			printTopic("UPDATE", newObj)
		},
		DeleteFunc: func(obj interface{}) {
			if tomb, ok := obj.(cache.DeletedFinalStateUnknown); ok {
				obj = tomb.Obj
			}
			if u, ok := obj.(*unstructured.Unstructured); ok {
				fmt.Printf("DELETE %s/%s\n", u.GetNamespace(), u.GetName())
			}
		},
	})

	stopCh := make(chan struct{})
	go informer.Run(stopCh)

	if !cache.WaitForCacheSync(stopCh, informer.HasSynced) {
		panic("failed to sync informer cache")
	}
	fmt.Println("informer synced, watching KafkaTopic resources...")

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	close(stopCh)
}

func printTopic(event string, obj interface{}) {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		fmt.Printf("%s: unexpected type %T\n", event, obj)
		return
	}

	spec, err := topicSpec(u)
	if err != nil {
		fmt.Printf("%s %s/%s: %v\n", event, u.GetNamespace(), u.GetName(), err)
		return
	}
	fmt.Printf("%s %s/%s %+v\n", event, u.GetNamespace(), u.GetName(), spec)
}

func topicSpec(u *unstructured.Unstructured) (models.KafkaTopicSpec, error) {
	var spec models.KafkaTopicSpec

	specMap, found, err := unstructured.NestedMap(u.Object, "spec")
	if err != nil {
		return spec, fmt.Errorf("read spec: %w", err)
	}
	if !found {
		return spec, fmt.Errorf("spec is missing")
	}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(specMap, &spec); err != nil {
		return spec, fmt.Errorf("convert spec: %w", err)
	}
	if spec.TopicName == "" {
		spec.TopicName = u.GetName()
	}
	return spec, nil
}
