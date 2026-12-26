package kafka

import (
	"context"
	"fmt"
	"maps"
	"sync"
)

type FakeAdmin struct {
	mu     sync.Mutex            
	topics map[string]*TopicInfo 
}

var _ Admin = (*FakeAdmin)(nil)

func NewFakeAdmin() *FakeAdmin {
	return &FakeAdmin{topics: map[string]*TopicInfo{}}
}

func (f *FakeAdmin) Topic(name string) *TopicInfo {
	f.mu.Lock()
	defer f.mu.Unlock()
	return copyTopic(f.topics[name])
}

func (f *FakeAdmin) GetTopic(ctx context.Context, name string) (*TopicInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return copyTopic(f.topics[name]), nil
}

func (f *FakeAdmin) CreateTopic(ctx context.Context, t TopicInfo) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, exists := f.topics[t.Name]; exists {
		return nil
	}
	f.topics[t.Name] = copyTopic(&t)
	return nil
}

func (f *FakeAdmin) AddPartitions(ctx context.Context, name string, total int32) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	topic, exists := f.topics[name]
	if !exists {
		return fmt.Errorf("topic %q does not exist", name)
	}
	if total <= topic.Partitions {
		return fmt.Errorf("topic %q has %d partitions, cannot set %d", name, topic.Partitions, total)
	}
	topic.Partitions = total
	return nil
}

func (f *FakeAdmin) UpdateConfig(ctx context.Context, name string, set map[string]string, remove []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	topic, exists := f.topics[name]
	if !exists {
		return fmt.Errorf("topic %q does not exist", name)
	}
	for k, v := range set {
		topic.Config[k] = v
	}
	for _, k := range remove {
		delete(topic.Config, k)
	}
	return nil
}

func (f *FakeAdmin) DeleteTopic(ctx context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.topics, name)
	return nil
}

func copyTopic(t *TopicInfo) *TopicInfo {
	if t == nil {
		return nil
	}
	c := *t                         // copies the plain fields
	c.Config = maps.Clone(t.Config) // a map is a reference, so it needs its own copy
	if c.Config == nil {
		c.Config = map[string]string{}
	}
	return &c
}
