package deploy

import (
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"strings"

	deploymentspb "github.com/nitrictech/nitric/core/pkg/proto/deployments/v1"
	"github.com/pulumi/pulumi-command/sdk/go/command/remote"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi"
)

const (
	kafkaPort  = 9092
	kafkaImage = "apache/kafka:3.7.0"
)

// generateKafkaClusterID returns a 22-character URL-safe base64 UUID,
// which is the format Kafka uses for its KRaft cluster identifier.
func generateKafkaClusterID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func (a *NitricCustomPulumiProvider) Topic(ctx *pulumi.Context, parent pulumi.Resource, name string, config *deploymentspb.Topic) error {
	// Start the Kafka cluster only on the first Topic resource; subsequent
	// topics reuse the already-running brokers.
	if len(a.kafkaBrokerResources) == 0 {
		if err := a.startKafkaCluster(ctx, parent); err != nil {
			return err
		}
	}

	return a.createKafkaTopic(ctx, parent, name)
}

// startKafkaCluster starts one apache/kafka broker per configured host in
// KRaft combined (broker+controller) mode.  All brokers share a single
// generated cluster UUID so they form one cluster without an external
// ZooKeeper or pre-format step.
func (a *NitricCustomPulumiProvider) startKafkaCluster(ctx *pulumi.Context, parent pulumi.Resource) error {
	clusterID, err := generateKafkaClusterID()
	if err != nil {
		return fmt.Errorf("failed to generate kafka cluster ID: %w", err)
	}

	kafkaCfg := a.config.Kafka
	nHosts := len(a.config.Hosts)

	// Build the quorum voters string: "1@host1:9093,2@host2:9093,..."
	voterParts := make([]string, nHosts)
	for i, h := range a.config.Hosts {
		voterParts[i] = fmt.Sprintf("%d@%s:9093", i+1, h.Host)
	}
	quorumVoters := strings.Join(voterParts, ",")

	// Build the comma-separated bootstrap address list for clients.
	brokerParts := make([]string, nHosts)
	for i, h := range a.config.Hosts {
		brokerParts[i] = fmt.Sprintf("%s:%d", h.Host, kafkaPort)
	}

	for i, h := range a.config.Hosts {
		conn := a.Connections[i]
		brokerName := fmt.Sprintf("kafka-broker-%d", i+1)

		startCmd := fmt.Sprintf(`
			docker rm -f %s || true
			docker run -d \
			--name %s \
			--network host \
			--restart unless-stopped \
			-e KAFKA_NODE_ID=%d \
			-e KAFKA_PROCESS_ROLES=broker,controller \
			-e KAFKA_LISTENERS=PLAINTEXT://:%d,CONTROLLER://:9093 \
			-e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://%s:%d \
			-e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
			-e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
			-e KAFKA_CONTROLLER_QUORUM_VOTERS=%s \
			-e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=%d \
			-e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=%d \
			-e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=%d \
			-e KAFKA_DEFAULT_REPLICATION_FACTOR=%d \
			-e CLUSTER_ID=%s \
			%s
		`,
			brokerName,
			brokerName,
			i+1,
			kafkaPort,
			h.Host, kafkaPort,
			quorumVoters,
			kafkaCfg.OffsetsReplicationFactor,
			kafkaCfg.ReplicationFactor,
			kafkaCfg.MinInsyncReplicas,
			kafkaCfg.ReplicationFactor,
			clusterID,
			kafkaImage,
		)

		broker, err := remote.NewCommand(ctx, brokerName, &remote.CommandArgs{
			Connection: conn,
			Create:     pulumi.String(startCmd),
		}, pulumi.DependsOn([]pulumi.Resource{a.networkResource}), pulumi.Parent(parent))
		if err != nil {
			return fmt.Errorf("failed to start kafka broker %d: %w", i+1, err)
		}
		a.kafkaBrokerResources = append(a.kafkaBrokerResources, broker)
	}

	a.kafkaBrokerAddrs = strings.Join(brokerParts, ",")
	ctx.Export("kafka_bootstrap_addrs", pulumi.String(a.kafkaBrokerAddrs))

	return nil
}

// createKafkaTopic waits for the first broker to be ready, then creates the
// topic with the configured partition count and replication factor.
func (a *NitricCustomPulumiProvider) createKafkaTopic(ctx *pulumi.Context, parent pulumi.Resource, name string) error {
	masterHost := a.config.Hosts[0].Host
	kafkaCfg := a.config.Kafka

	createCmd := fmt.Sprintf(
		`until docker exec kafka-broker-1 /opt/kafka/bin/kafka-topics.sh \
			--list --bootstrap-server localhost:%d 2>/dev/null; do sleep 2; done && \
		docker exec kafka-broker-1 /opt/kafka/bin/kafka-topics.sh \
			--create --if-not-exists \
			--topic %s \
			--bootstrap-server %s:%d \
			--partitions %d \
			--replication-factor %d`,
		kafkaPort,
		name, masterHost, kafkaPort,
		kafkaCfg.PartitionsPerTopic,
		kafkaCfg.ReplicationFactor,
	)

	_, err := remote.NewCommand(ctx, fmt.Sprintf("create-kafka-topic-%s", name), &remote.CommandArgs{
		Connection: a.Connections[0],
		Create:     pulumi.String(createCmd),
	}, pulumi.DependsOn(a.kafkaBrokerResources), pulumi.Parent(parent))

	return err
}
