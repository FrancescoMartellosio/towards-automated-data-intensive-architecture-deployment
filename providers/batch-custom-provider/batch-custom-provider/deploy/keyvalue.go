package deploy

import (
	"fmt"

	deploymentspb "github.com/nitrictech/nitric/core/pkg/proto/deployments/v1"
	"github.com/pulumi/pulumi-docker/sdk/v4/go/docker"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	redisImage = "redis:7"
	redisPort  = 6379
)

func (n *NitricCustomPulumiProvider) KeyValueStore(ctx *pulumi.Context, parent pulumi.Resource, name string, config *deploymentspb.KeyValueStore) error {
	if n.config == nil {
		return status.Error(codes.Internal, "provider config not initialized")
	}
	if len(n.config.Hosts) == 0 {
		return status.Error(codes.InvalidArgument, "no hosts defined in nitric.custom.yaml")
	}
	if n.network == nil {
		return status.Error(codes.Internal, "docker network not initialized in Pre()")
	}

	// Deploy the Redis container using the shared master Docker provider from Pre().
	image, err := docker.NewRemoteImage(ctx, name+"-redis-image", &docker.RemoteImageArgs{
		Name: pulumi.String(redisImage),
	}, pulumi.Provider(n.DockerProviders[0]), pulumi.Parent(parent))
	if err != nil {
		return fmt.Errorf("failed to pull Redis image: %w", err)
	}

	_, err = docker.NewContainer(ctx, name+"-redis-container", &docker.ContainerArgs{
		Image: image.ImageId,
		Name:  pulumi.String(name + "-redis"),
		Labels: docker.ContainerLabelArray{
			docker.ContainerLabelArgs{
				Label: pulumi.String("nitric-provider"),
				Value: pulumi.String("true"),
			},
			docker.ContainerLabelArgs{
				Label: pulumi.String("nitric-resource-type"),
				Value: pulumi.String("docker:kv"),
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
				Name: n.network.Name,
			},
		},
		Ports: docker.ContainerPortArray{
			&docker.ContainerPortArgs{
				Internal: pulumi.Int(redisPort),
				External: pulumi.Int(redisPort),
			},
		},
		Restart: pulumi.String("always"),
	}, pulumi.Provider(n.DockerProviders[0]), pulumi.Parent(parent))
	if err != nil {
		return fmt.Errorf("failed to create Redis container: %w", err)
	}

	// Track the address so Service() can inject it via REDIS_ADDRS if needed.
	n.redisAddrs[name] = fmt.Sprintf("%s-redis:%d", name, redisPort)

	ctx.Export("kvstore_"+name+"_redis_addr", pulumi.String(fmt.Sprintf("%s-redis:%d", name, redisPort)))

	return nil
}
