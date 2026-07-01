package deploy

import (

	deploymentspb "github.com/nitrictech/nitric/core/pkg/proto/deployments/v1"
	"github.com/pulumi/pulumi-command/sdk/go/command/remote"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi"
)

const postgresImage = "postgres:15-alpine"

func (n *NitricCustomPulumiProvider) Spark(ctx *pulumi.Context, parent pulumi.Resource, name string, config *deploymentspb.Spark) error {
    masterConn := n.Connections[0]

    // Just deploy the Database. 
    // No "Init" here, because your Go code will create tables on-demand.
    _, err := remote.NewCommand(ctx, name+"-postgres-db", &remote.CommandArgs{
        Connection: masterConn,
        Create: pulumi.Sprintf(`
            docker rm -f postgres-state || true
            docker run -d \
            --name postgres-state \
            --network host \
            -v postgres_data:/var/lib/postgresql/data \
            -e POSTGRES_PASSWORD=password \
            -e POSTGRES_USER=nitric \
            -e POSTGRES_DB=state_db \
            %s
        `, postgresImage),
    }, pulumi.Parent(parent))

    return err
}