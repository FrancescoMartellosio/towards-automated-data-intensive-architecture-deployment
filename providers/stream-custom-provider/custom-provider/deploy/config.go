package deploy

import "github.com/mitchellh/mapstructure"

type SSHHostConfig struct {
	Host string `mapstructure:"host"`
	Port int    `mapstructure:"port"`
	User string `mapstructure:"user"`
}

type SparkConfig struct {
	WorkersPerHost    int `mapstructure:"workersPerHost"`
	WorkerCores       int `mapstructure:"workerCores"`
	WorkerMemoryGB    int `mapstructure:"workerMemoryGB"`
	ShufflePartitions int `mapstructure:"shufflePartitions"`
}

type KafkaConfig struct {
	ReplicationFactor        int `mapstructure:"replicationFactor"`
	MinInsyncReplicas        int `mapstructure:"minInsyncReplicas"`
	PartitionsPerTopic       int `mapstructure:"partitionsPerTopic"`
	OffsetsReplicationFactor int `mapstructure:"offsetsReplicationFactor"`
}

type RedisConfig struct {
	ReplicasPerPrimary int `mapstructure:"replicasPerPrimary"`
}

type CustomConfig struct {
	Hosts  []SSHHostConfig `mapstructure:"hosts"`
	SSHKey string          `mapstructure:"sshKey"`
	Spark  SparkConfig     `mapstructure:"spark"`
	Kafka  KafkaConfig     `mapstructure:"kafka"`
	Redis  RedisConfig     `mapstructure:"redis"`
}

func ConfigFromAttributes(attributes map[string]interface{}) (*CustomConfig, error) {
	config := &CustomConfig{}
	if err := mapstructure.Decode(attributes, config); err != nil {
		return nil, err
	}

	// Apply defaults for zero values so omitting a key in nitric.custom.yaml
	// still produces a sensible 3-VM distributed configuration.
	if config.Spark.WorkersPerHost == 0 {
		config.Spark.WorkersPerHost = 1
	}
	if config.Spark.WorkerCores == 0 {
		config.Spark.WorkerCores = 2
	}
	if config.Spark.WorkerMemoryGB == 0 {
		config.Spark.WorkerMemoryGB = 2
	}
	if config.Spark.ShufflePartitions == 0 {
		config.Spark.ShufflePartitions = 6
	}
	if config.Kafka.ReplicationFactor == 0 {
		config.Kafka.ReplicationFactor = 3
	}
	if config.Kafka.MinInsyncReplicas == 0 {
		config.Kafka.MinInsyncReplicas = 2
	}
	if config.Kafka.PartitionsPerTopic == 0 {
		config.Kafka.PartitionsPerTopic = 3
	}
	if config.Kafka.OffsetsReplicationFactor == 0 {
		config.Kafka.OffsetsReplicationFactor = 3
	}
	// RedisConfig.ReplicasPerPrimary defaults to 0 (primary-only cluster)

	return config, nil
}
