package deploy

import (
	"fmt"

	deploymentspb "github.com/nitrictech/nitric/core/pkg/proto/deployments/v1"
	"github.com/pulumi/pulumi-command/sdk/go/command/remote"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi"
)

const analyticsPostgresImage = "postgres:15-alpine"

// AnalyticsService deploys a PostgreSQL container to back the materialized-view
// analytics engine. 
func (n *NitricCustomPulumiProvider) AnalyticsService(
	ctx *pulumi.Context,
	parent pulumi.Resource,
	name string,
	config *deploymentspb.AnalyticsService,
) error {
	if len(n.Connections) == 0 {
		return fmt.Errorf("provider connections not initialized")
	}

	masterConn := n.Connections[0]
	masterHost := n.config.Hosts[0].Host

	_, err := remote.NewCommand(ctx, name+"-analytics-postgres", &remote.CommandArgs{
		Connection: masterConn,
		Create: pulumi.Sprintf(`
			docker rm -f analytics-postgres || true
			docker run -d \
			  --name analytics-postgres \
			  --network host \
			  -v analytics_postgres_data:/var/lib/postgresql/data \
			  -e POSTGRES_PASSWORD=password \
			  -e POSTGRES_USER=nitric \
			  -e POSTGRES_DB=analytics_db \
			  %s
		`, analyticsPostgresImage),
	}, pulumi.Parent(parent))
	if err != nil {
		return fmt.Errorf("failed to start analytics-postgres: %w", err)
	}


	n.analyticsPostgresDSN = fmt.Sprintf(
		"postgres://nitric:password@172.17.0.1:5432/analytics_db",
	)
	ctx.Export("analytics_postgres_host_"+name, pulumi.String(masterHost))

	return nil
}
