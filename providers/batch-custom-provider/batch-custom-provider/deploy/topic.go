package deploy

import (
	"fmt"

	deploymentspb "github.com/nitrictech/nitric/core/pkg/proto/deployments/v1"
	"github.com/pulumi/pulumi-command/sdk/go/command/remote"
	"github.com/pulumi/pulumi-docker/sdk/v4/go/docker"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi"
)

const kafkaPort = 9092

func (a *NitricCustomPulumiProvider) Topic(ctx *pulumi.Context, parent pulumi.Resource, name string, config *deploymentspb.Topic) error {
	masterConn := a.Connections[0]

	// create the Kafka broker only once, no matter how many topics are declared.
	if a.kafkaBroker == nil {
		broker, err := docker.NewContainer(ctx, "kafka-cluster-broker", &docker.ContainerArgs{
			Image: pulumi.String("apache/kafka:latest"),
			Name:  pulumi.String("kafka-broker"),
			NetworksAdvanced: docker.ContainerNetworksAdvancedArray{
				&docker.ContainerNetworksAdvancedArgs{
					Name: a.network.Name,
				},
			},
			Envs: pulumi.StringArray{
				pulumi.String("KAFKA_NODE_ID=1"),
				pulumi.String("KAFKA_PROCESS_ROLES=broker,controller"),
				pulumi.String(fmt.Sprintf("KAFKA_LISTENERS=PLAINTEXT://:%d,CONTROLLER://:9093", kafkaPort)),
				pulumi.String(fmt.Sprintf("KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://%s:%d", a.config.Hosts[0].Host, kafkaPort)),
				pulumi.String("KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER"),
				pulumi.String("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT"),
				pulumi.String("KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093"),
				pulumi.String("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1"),
			},
			Ports: docker.ContainerPortArray{
				&docker.ContainerPortArgs{
					Internal: pulumi.Int(kafkaPort),
					External: pulumi.Int(kafkaPort),
				},
			},
		}, pulumi.Provider(a.DockerProviders[0]))
		if err != nil {
			return err
		}
		a.kafkaBroker = broker
		a.kafkaBrokerAddr = fmt.Sprintf("%s:%d", a.config.Hosts[0].Host, kafkaPort)
	}

	// create the individual Kafka topic via remote command.
	// wait for the broker to be ready before issuing the create command.
	_, err := remote.NewCommand(ctx, fmt.Sprintf("create-kafka-topic-%s", name), &remote.CommandArgs{
		Connection: masterConn,
		Create: pulumi.Sprintf(
			`until docker exec kafka-broker /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092 2>/dev/null; do sleep 2; done && `+
				`docker exec kafka-broker /opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic %s --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1`,
			name,
		),
	}, pulumi.DependsOn([]pulumi.Resource{a.kafkaBroker}))

	return err
}
