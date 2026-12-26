package kafka

import (
	"context"
	"errors"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type FranzAdmin struct {
	client *kgo.Client  //connection to the brokers
	admin  *kadm.Client //admin api built on top of connection
}

var _ Admin = (*FranzAdmin)(nil)

func NewFranzAdmin(brokers []string) (*FranzAdmin, error) {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return nil, err
	}
	return &FranzAdmin{client: client, admin: kadm.NewClient(client)}, nil
}

func (f *FranzAdmin) GetTopic(ctx context.Context, name string) (*TopicInfo, error) {
	topics, err := f.admin.ListTopics(ctx, name)
	if err != nil {
		return nil, err
	}
	detail, found := topics[name]
	if !found || errors.Is(detail.Err, kerr.UnknownTopicOrPartition) {
		return nil, nil
	}
	if detail.Err != nil {
		return nil, detail.Err
	}

	topicInfo := TopicInfo{
		Name:       name,
		Partitions: int32(len(detail.Partitions)),
		Config:     map[string]string{},
	}
	if p0, ok := detail.Partitions[0]; ok {
		topicInfo.ReplicationFactor = int32(len(p0.Replicas))
	}

	resources, err := f.admin.DescribeTopicConfigs(ctx, name)
	if err != nil {
		return nil, err
	}
	for _, resource := range resources {
		if resource.Err != nil {
			return nil, resource.Err
		}
		for _, c := range resource.Configs {
			if c.Source == kmsg.ConfigSourceDynamicTopicConfig {
				topicInfo.Config[c.Key] = c.MaybeValue()
			}
		}
	}

	return &topicInfo, nil
}
func (f *FranzAdmin) CreateTopic(ctx context.Context, t TopicInfo) error {
	config := make(map[string]*string, len(t.Config))

	for k, v := range t.Config {
		config[k] = &(v)
	}
	resp, err := f.admin.CreateTopic(ctx,
		t.Partitions,
		int16(t.ReplicationFactor),
		config,
		t.Name)

	if err != nil {
		return err
	}
	if resp.Err != nil && !errors.Is(resp.Err, kerr.TopicAlreadyExists) {
		return resp.Err
	}
	return nil
}
func (f *FranzAdmin) AddPartitions(ctx context.Context, name string, total int32) error {
	resps, err := f.admin.UpdatePartitions(ctx, int(total), name)
	if err != nil {
		return err
	}
	if resp, ok := resps[name]; ok && resp.Err != nil {
		return resp.Err
	}
	return nil
}

func (f *FranzAdmin) UpdateConfig(ctx context.Context, name string, set map[string]string, remove []string) error {
	var changes []kadm.AlterConfig
	for k, v := range set {
		changes = append(changes, kadm.AlterConfig{Op: kadm.SetConfig, Name: k, Value: &v})
	}
	for _, k := range remove {
		changes = append(changes, kadm.AlterConfig{Op: kadm.DeleteConfig, Name: k})
	}
	if len(changes) == 0 {
		return nil // nothing to change, skip the network call
	}

	resps, err := f.admin.AlterTopicConfigs(ctx, changes, name)
	if err != nil {
		return err
	}
	for _, resp := range resps {
		if resp.Err != nil {
			return resp.Err
		}
	}
	return nil
}

func (f *FranzAdmin) DeleteTopic(ctx context.Context, name string) error {
	resp, err := f.admin.DeleteTopic(ctx, name)
	if err != nil {
		return err
	}
	if resp.Err != nil && !errors.Is(resp.Err, kerr.UnknownTopicOrPartition) {
		return resp.Err
	}
	return nil
}

func (f *FranzAdmin) Close() {
	f.client.Close()
}
