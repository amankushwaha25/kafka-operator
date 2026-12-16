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
	"k8s.io/client-go/util/workqueue"

	"github.com/amankushwaha25/kafka-operator/api/v1alpha1"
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

	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[string]())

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

	_, err = informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			enqueue(queue, obj)
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			enqueue(queue, newObj)
		},
		DeleteFunc: func(obj interface{}) {
			enqueue(queue, obj)
		},
	})
	if err != nil {
		panic(err.Error())
	}

	stopCh := make(chan struct{})
	go informer.Run(stopCh)

	if !cache.WaitForCacheSync(stopCh, informer.HasSynced) {
		panic("failed to sync informer cache")
	}
	fmt.Println("informer synced, watching KafkaTopic resources...")

	go runWorker(queue)

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh
	close(stopCh)
	queue.ShutDown()
}

func enqueue(queue workqueue.TypedRateLimitingInterface[string], obj interface{}) {
	key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(obj)
	if err != nil {
		fmt.Println("get key:", err)
		return
	}
	queue.Add(key)
}

func runWorker(queue workqueue.TypedRateLimitingInterface[string]) {
	for processNext(queue) {
	}
}

func processNext(queue workqueue.TypedRateLimitingInterface[string]) bool {
	key, shutdown := queue.Get()
	if shutdown {
		return false
	}
	defer queue.Done(key)

	err := reconcile(key)
	if err != nil {
		fmt.Printf("reconcile %s failed, retrying: %v\n", key, err)
		queue.AddRateLimited(key)
		return true
	}

	queue.Forget(key)
	return true
}

func topicSpec(u *unstructured.Unstructured) (v1alpha1.KafkaTopicSpec, error) {
	var spec v1alpha1.KafkaTopicSpec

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

func reconcile(key string) error {
	fmt.Println("reconcile", key)
	return nil
}
