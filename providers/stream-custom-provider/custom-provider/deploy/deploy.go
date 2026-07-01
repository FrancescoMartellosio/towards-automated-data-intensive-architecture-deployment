package deploy

import (
	"fmt"
	"os"
	"strings"

	_ "embed"

	"github.com/nitrictech/nitric/cloud/common/deploy"
	"github.com/nitrictech/nitric/cloud/common/deploy/provider"
	"github.com/nitrictech/nitric/cloud/common/deploy/pulumix"
	deploymentspb "github.com/nitrictech/nitric/core/pkg/proto/deployments/v1"
	resourcespb "github.com/nitrictech/nitric/core/pkg/proto/resources/v1"
	"github.com/pulumi/pulumi-command/sdk/go/command/remote"
	"github.com/pulumi/pulumi-docker/sdk/v4/go/docker"
	"github.com/pulumi/pulumi/sdk/v3/go/auto"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type NitricCustomPulumiProvider struct {
	*deploy.CommonStackDetails
	StackId string
	config  *CustomConfig

	SSHKey          pulumi.String
	Connections     map[int]*remote.ConnectionArgs
	DockerProviders map[int]*docker.Provider

	// networkResource is the Pulumi resource that creates the overlay network.
	// All containers that need to join "nitric-net" must DependsOn this.
	networkResource pulumi.Resource

	// kafkaBrokerResources holds the remote commands that started each Kafka
	// broker, so topic creation can DependsOn all brokers being up.
	kafkaBrokerResources []pulumi.Resource

	// kafkaBrokerAddrs is the comma-separated Kafka bootstrap list
	// (e.g. "192.168.1.1:9092,192.168.1.2:9092,192.168.1.3:9092").
	kafkaBrokerAddrs string

	// redisClusterAddrs is the comma-separated list of Redis cluster nodes
	// (primary port 6379 on every host).
	redisClusterAddrs string

	// redisClusterResource is the remote.Command that runs redis-cli --cluster
	// create.  Services must DependsOn this so they start after the cluster is
	// fully formed and accepting connections.
	redisClusterResource pulumi.Resource

	sparkStreamingAddr string
}

var _ provider.NitricPulumiProvider = (*NitricCustomPulumiProvider)(nil)

func (a *NitricCustomPulumiProvider) Config() (auto.ConfigMap, error) {
	return auto.ConfigMap{
		"docker:version": auto.ConfigValue{Value: deploy.PulumiDockerVersion},
	}, nil
}

func (a *NitricCustomPulumiProvider) Init(attributes map[string]interface{}) error {
	var err error

	a.CommonStackDetails, err = deploy.CommonStackDetailsFromAttributes(attributes)
	if err != nil {
		return status.Errorf(codes.InvalidArgument, err.Error())
	}

	a.config, err = ConfigFromAttributes(attributes)
	if err != nil {
		return status.Errorf(codes.InvalidArgument, "bad stack configuration: %s", err)
	}

	return nil
}

func (a *NitricCustomPulumiProvider) Order(resources []*deploymentspb.Resource) []*deploymentspb.Resource {
	typeOrder := []resourcespb.ResourceType{
		resourcespb.ResourceType_Topic,
		resourcespb.ResourceType_KeyValueStore,
		resourcespb.ResourceType_AnalyticsService,
		resourcespb.ResourceType_Service,
		resourcespb.ResourceType_SqlDatabase,
		resourcespb.ResourceType_Secret,
		resourcespb.ResourceType_Queue,
		resourcespb.ResourceType_Bucket,
		resourcespb.ResourceType_Api,
		resourcespb.ResourceType_Websocket,
		resourcespb.ResourceType_Schedule,
		resourcespb.ResourceType_Http,
		resourcespb.ResourceType_Policy,
	}
	sorted := []*deploymentspb.Resource{}
	for _, t := range typeOrder {
		for _, r := range resources {
			if r.Id.Type == t {
				sorted = append(sorted, r)
			}
		}
	}
	return sorted
}

func (a *NitricCustomPulumiProvider) Pre(ctx *pulumi.Context, resources []*pulumix.NitricPulumiResource[any]) error {
	if a.config == nil {
		return fmt.Errorf("provider config was not initialized in Init")
	}

	a.Connections = make(map[int]*remote.ConnectionArgs)

	sshKeyData, err := os.ReadFile(a.config.SSHKey)
	if err != nil {
		return fmt.Errorf("failed to read sshKey: %w", err)
	}
	a.SSHKey = pulumi.String(string(sshKeyData))

	// ── Step 1: Bootstrap Docker on every host ───────────────────────────────
	bootstraps := make([]pulumi.Resource, len(a.config.Hosts))
	for i, host := range a.config.Hosts {
		if host.Port == 0 {
			host.Port = 22
		}
		conn := &remote.ConnectionArgs{
			Host:       pulumi.String(host.Host),
			User:       pulumi.String(host.User),
			Port:       pulumi.Float64(float64(host.Port)),
			PrivateKey: a.SSHKey,
		}
		a.Connections[i] = conn

		b, err := remote.NewCommand(ctx, fmt.Sprintf("bootstrap-host-%d", i), &remote.CommandArgs{
			Connection: conn,
			Create:     pulumi.String("if ! command -v docker >/dev/null; then curl -fsSL https://get.docker.com | sh; fi"),
		})
		if err != nil {
			return err
		}
		bootstraps[i] = b
	}

	master := a.config.Hosts[0]
	if master.Port == 0 {
		master.Port = 22
	}
	masterConn := a.Connections[0]

	// ── Step 2: Init Docker Swarm on master ──────────────────────────────────
	// "|| true" makes it idempotent if the node is already the Swarm manager.
	swarmInit, err := remote.NewCommand(ctx, "swarm-init", &remote.CommandArgs{
		Connection: masterConn,
		Create: pulumi.Sprintf(
			"docker swarm init --advertise-addr %s 2>/dev/null || true",
			master.Host,
		),
	}, pulumi.DependsOn(bootstraps))
	if err != nil {
		return fmt.Errorf("failed to init docker swarm: %w", err)
	}

	// ── Step 3: Retrieve the worker join token ───────────────────────────────
	joinToken, err := remote.NewCommand(ctx, "swarm-join-token", &remote.CommandArgs{
		Connection: masterConn,
		Create:     pulumi.String("docker swarm join-token worker -q"),
	}, pulumi.DependsOn([]pulumi.Resource{swarmInit}))
	if err != nil {
		return fmt.Errorf("failed to get swarm join token: %w", err)
	}

	// ── Step 4: Join every worker host to the Swarm ──────────────────────────
	joinDeps := []pulumi.Resource{joinToken}
	for i := 1; i < len(a.config.Hosts); i++ {
		j, err := remote.NewCommand(ctx, fmt.Sprintf("swarm-join-%d", i), &remote.CommandArgs{
			Connection: a.Connections[i],
			// Leave first so re-deployments are idempotent; join is then clean.
			Create: pulumi.Sprintf(
				"docker swarm leave --force 2>/dev/null || true; docker swarm join --token %s %s:2377",
				joinToken.Stdout,
				master.Host,
			),
		}, pulumi.DependsOn([]pulumi.Resource{joinToken}))
		if err != nil {
			return fmt.Errorf("failed to join host %d to swarm: %w", i, err)
		}
		joinDeps = append(joinDeps, j)
	}

	// ── Step 5: Create the attachable overlay network on master ─────────────
	// "|| true" keeps it idempotent across re-deployments.
	createNet, err := remote.NewCommand(ctx, "create-overlay-net", &remote.CommandArgs{
		Connection: masterConn,
		Create: pulumi.String(
			"docker network create --driver overlay --attachable nitric-net 2>/dev/null || true",
		),
	}, pulumi.DependsOn(joinDeps))
	if err != nil {
		return fmt.Errorf("failed to create overlay network: %w", err)
	}
	a.networkResource = createNet

	// ── Step 6: Docker SSH provider for service container deployments ────────
	if a.DockerProviders == nil {
		a.DockerProviders = make(map[int]*docker.Provider)
	}
	sshURL := fmt.Sprintf("ssh://%s@%s:%d", master.User, master.Host, master.Port)
	masterDockerProv, err := docker.NewProvider(ctx, "master-docker-prov", &docker.ProviderArgs{
		Host: pulumi.String(sshURL),
		SshOpts: pulumi.StringArray{
			pulumi.String("-i"), pulumi.String(a.config.SSHKey),
			pulumi.String("-o"), pulumi.String("StrictHostKeyChecking=no"),
		},
	})
	if err != nil {
		return err
	}
	a.DockerProviders[0] = masterDockerProv

	return nil
}

func (a *NitricCustomPulumiProvider) Post(ctx *pulumi.Context) error {
	return nil
}

func (a *NitricCustomPulumiProvider) Result(ctx *pulumi.Context) (pulumi.StringOutput, error) {
	outputs := []interface{}{}

	output, ok := pulumi.All(outputs...).ApplyT(func(details []interface{}) string {
		stringyOutputs := make([]string, len(details))
		for i, d := range details {
			stringyOutputs[i] = d.(string)
		}
		return strings.Join(stringyOutputs, "\n")
	}).(pulumi.StringOutput)

	if !ok {
		return pulumi.StringOutput{}, fmt.Errorf("failed to generate pulumi output")
	}

	return output, nil
}

func NewNitricCustomPulumiProvider() *NitricCustomPulumiProvider {
	return &NitricCustomPulumiProvider{}
}
