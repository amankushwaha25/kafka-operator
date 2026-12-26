package kafka

import "context"

type TopicInfo struct {
	Name              string
	Partitions        int32
	ReplicationFactor int32
	Config            map[string]string
}

type Admin interface {
	GetTopic(ctx context.Context, name string) (*TopicInfo, error)
	CreateTopic(ctx context.Context, t TopicInfo) error
	AddPartitions(ctx context.Context, name string, total int32) error
	UpdateConfig(ctx context.Context, name string, set map[string]string, remove []string) error
	DeleteTopic(ctx context.Context, name string) error
}
