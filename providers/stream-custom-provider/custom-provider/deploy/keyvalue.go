package deploy

import (
	"fmt"
	"strings"

	deploymentspb "github.com/nitrictech/nitric/core/pkg/proto/deployments/v1"
	"github.com/pulumi/pulumi-command/sdk/go/command/remote"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	redisImage = "redis:7"
	redisPort  = 6379
)

// KeyValueStore creates a Redis Cluster distributed across all configured hosts.
// All named KV stores share a single cluster; keys are namespaced by store name
// in the runtime.  The cluster is only created once regardless of how many
// KeyValueStore resources are declared.
func (n *NitricCustomPulumiProvider) KeyValueStore(ctx *pulumi.Context, parent pulumi.Resource, name string, config *deploymentspb.KeyValueStore) error {
	if n.config == nil {
		return status.Error(codes.Internal, "provider config not initialized")
	}
	if len(n.config.Hosts) == 0 {
		return status.Error(codes.InvalidArgument, "no hosts defined in nitric.custom.yaml")
	}
	if n.networkResource == nil {
		return status.Error(codes.Internal, "overlay network not initialized in Pre()")
	}

	if n.redisClusterAddrs != "" {
		return nil
	}

	redisCfg := n.config.Redis

	//  start Redis nodes on every host 

	var redisNodes []pulumi.Resource
	var allAddrs []string

	for i, h := range n.config.Hosts {
		conn := n.Connections[i]

		ports := []int{redisPort}
		if redisCfg.ReplicasPerPrimary > 0 {
			ports = append(ports, redisPort+1) // 6380 for the replica instance
		}

		for _, port := range ports {
			nodeName := fmt.Sprintf("redis-node-%d-p%d", i, port)
			startCmd := fmt.Sprintf(`
				docker rm -f %s || true
				mkdir -p /data/redis-%d-p%d
				docker run -d \
				--name %s \
				--network host \
				--restart unless-stopped \
				-v /data/redis-%d-p%d:/data \
				%s \
				--port %d \
				--cluster-enabled yes \
				--cluster-config-file /data/nodes-%d-p%d.conf \
				--cluster-node-timeout 5000 \
				--appendonly yes
			`,
				nodeName,
				i, port,
				nodeName,
				i, port,
				redisImage,
				port,
				i, port,
			)

			node, err := remote.NewCommand(ctx, nodeName, &remote.CommandArgs{
				Connection: conn,
				Create:     pulumi.String(startCmd),
			}, pulumi.DependsOn([]pulumi.Resource{n.networkResource}), pulumi.Parent(parent))
			if err != nil {
				return fmt.Errorf("failed to start redis node %s: %w", nodeName, err)
			}
			redisNodes = append(redisNodes, node)
			allAddrs = append(allAddrs, fmt.Sprintf("%s:%d", h.Host, port))
		}
	}

	// ── Step 2: Form the Redis Cluster ───────────────────────────────────────
	// redis-cli --cluster create is idempotent when all nodes are already
	// clustered; the "|| true" silences the harmless error on re-deployment.
	clusterCreateCmd := fmt.Sprintf(
		"sleep 3 && docker run --rm --network host %s redis-cli --cluster create %s --cluster-replicas %d --cluster-yes || true",
		redisImage,
		strings.Join(allAddrs, " "),
		redisCfg.ReplicasPerPrimary,
	)

	clusterCreate, err := remote.NewCommand(ctx, "redis-cluster-create", &remote.CommandArgs{
		Connection: n.Connections[0],
		Create:     pulumi.String(clusterCreateCmd),
	}, pulumi.DependsOn(redisNodes), pulumi.Parent(parent))
	if err != nil {
		return fmt.Errorf("failed to create redis cluster: %w", err)
	}

	// Store so service.go can DependsOn it, ensuring the cluster is formed
	// before any service container starts and tries to Ping Redis.
	n.redisClusterResource = clusterCreate

	// ── Step 3: Store primary addresses for the runtime ──────────────────────
	// Services receive these via the KV_CLUSTER_ADDRS env var.
	primaryAddrs := make([]string, len(n.config.Hosts))
	for i, h := range n.config.Hosts {
		primaryAddrs[i] = fmt.Sprintf("%s:%d", h.Host, redisPort)
	}
	n.redisClusterAddrs = strings.Join(primaryAddrs, ",")

	ctx.Export("redis_cluster_addrs", pulumi.String(n.redisClusterAddrs))

	return nil
}
