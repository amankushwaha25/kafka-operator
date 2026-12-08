package models

type KafkaTopicSpec struct {
	TopicName         string            `json:"topicName,omitempty" binding:"omitempty,max=249"`
	Partitions        int32             `json:"partitions" binding:"required,min=1"`
	ReplicationFactor int16             `json:"replicationFactor" binding:"required,min=1"`
	DeletionPolicy    string            `json:"deletionPolicy,omitempty" binding:"omitempty,oneof=Retain Delete"`
	Config            map[string]string `json:"config,omitempty"`
}
