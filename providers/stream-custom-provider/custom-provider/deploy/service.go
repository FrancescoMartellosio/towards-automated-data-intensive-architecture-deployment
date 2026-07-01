package deploy

import (
	"fmt"
	"strings"
	"time"

	"github.com/nitrictech/nitric/cloud/common/deploy/provider"
	"github.com/nitrictech/nitric/cloud/common/deploy/pulumix"
	"github.com/pulumi/pulumi-docker/sdk/v4/go/docker"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi"
)

// Service deploys a Nitric service to the master VM via Docker Hub and SSH.
func (n *NitricCustomPulumiProvider) Service(
	ctx *pulumi.Context,
	parent pulumi.Resource,
	name string,
	svcConfig *pulumix.NitricPulumiServiceConfig,
	runtime provider.RuntimeProvider,
) error {
	name = name + "subname"
	imgSrc := svcConfig.GetImage()
	if imgSrc == nil || imgSrc.GetUri() == "" {
		return fmt.Errorf("service %q must specify a valid image source", name)
	}

	repoUrl := fmt.Sprintf("docker.io/francescomartellosio/%s-new:%d", strings.ToLower(name), time.Now().Unix())

	localImg, err := NewDockerImage(ctx, name, &ImageArgs{
		SourceImage:   imgSrc.GetUri(),
		RepositoryUrl: pulumi.String(repoUrl),
		Runtime:       runtime(),
	}, pulumi.Parent(parent))
	if err != nil {
		return fmt.Errorf("failed to create Nitric image: %w", err)
	}

	if len(n.config.Hosts) == 0 {
		return fmt.Errorf("no hosts defined in nitric.custom.yaml for service deployment")
	}

	masterHost := n.config.Hosts[0]
	if masterHost.Port == 0 {
		masterHost.Port = 22
	}

	sshURL := fmt.Sprintf("ssh://%s@%s:%d", masterHost.User, masterHost.Host, masterHost.Port)
	dockerProvider, err := docker.NewProvider(ctx, name+"-ssh-provider", &docker.ProviderArgs{
		Host: pulumi.String(sshURL),
		SshOpts: pulumi.StringArray{
			pulumi.String("-i"), n.SSHKey,
			pulumi.String("-o"), pulumi.String("StrictHostKeyChecking=no"),
		},
	})
	if err != nil {
		return fmt.Errorf("failed to create Docker SSH provider: %w", err)
	}

	// Build environment: start from whatever the service declared, then add
	// the distributed infrastructure addresses so the runtime plugins can
	// connect to Kafka, Redis Cluster, and the Spark gRPC server.
	envMap := svcConfig.Env()
	envs := pulumi.StringArray{}
	for k, v := range envMap {
		envs = append(envs, pulumi.String(fmt.Sprintf("%s=%s", k, v)))
	}
	envs = append(envs,
		// Comma-separated Kafka bootstrap list (all brokers)
		pulumi.String(fmt.Sprintf("KAFKA_ADDRESS=%s", n.kafkaBrokerAddrs)),
		// Comma-separated Redis Cluster primary addresses
		pulumi.String(fmt.Sprintf("KV_CLUSTER_ADDRS=%s", n.redisClusterAddrs)),
		// Spark driver gRPC endpoint (always on master in --deploy-mode client)
		pulumi.String(fmt.Sprintf("SPARK_STREAMING_ADDR=%s", n.sparkStreamingAddr)),
	)

	remoteImg, err := docker.NewRemoteImage(ctx, name+"-remote-img", &docker.RemoteImageArgs{
		Name:        localImg.ImageName,
		KeepLocally: pulumi.Bool(false),
	}, pulumi.Provider(dockerProvider))
	if err != nil {
		return err
	}

	// Build the explicit dependency list so the container starts only after
	// the overlay network AND the Redis cluster are ready.  Kafka is not
	// included because the topic runtime connects lazily, not at startup.
	containerDeps := []pulumi.Resource{n.networkResource}
	if n.redisClusterResource != nil {
		containerDeps = append(containerDeps, n.redisClusterResource)
	}

	_, err = docker.NewContainer(ctx, name+"-container", &docker.ContainerArgs{
		Name:  pulumi.String(name),
		Image: remoteImg.Name,
		Labels: docker.ContainerLabelArray{
			docker.ContainerLabelArgs{
				Label: pulumi.String("nitric-provider"),
				Value: pulumi.String("true"),
			},
			docker.ContainerLabelArgs{
				Label: pulumi.String("nitric-resource-type"),
				Value: pulumi.String("service"),
			},
			docker.ContainerLabelArgs{
				Label: pulumi.String("nitric-resource-name"),
				Value: pulumi.String(name),
			},
			docker.ContainerLabelArgs{
				Label: pulumi.String("nitric-project"),
				Value: pulumi.String(ctx.Project()),
			},
		},
		NetworksAdvanced: docker.ContainerNetworksAdvancedArray{
			&docker.ContainerNetworksAdvancedArgs{
				// Use the overlay network so the container can reach other
				// services regardless of which host they land on.
				Name: pulumi.String("nitric-net"),
			},
		},
		Mounts: docker.ContainerMountArray{
			docker.ContainerMountArgs{
				Target: pulumi.String("/var/run/docker.sock"),
				Source: pulumi.String("/var/run/docker.sock"),
				Type:   pulumi.String("bind"),
			},
		},
		Restart: pulumi.String("always"),
		Envs:    envs,
	}, pulumi.Provider(dockerProvider), pulumi.Parent(parent),
		pulumi.DependsOn(containerDeps))
	if err != nil {
		return fmt.Errorf("failed to start container on VM: %w", err)
	}

	ctx.Export(name+"_service_addr", pulumi.String(masterHost.Host))

	return nil
}
