package deploy

import (
	"fmt"

	deploymentspb "github.com/nitrictech/nitric/core/pkg/proto/deployments/v1"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi"
)

func (n *NitricCustomPulumiProvider) Spark(ctx *pulumi.Context, parent pulumi.Resource, name string, config *deploymentspb.Spark) error {
	return fmt.Errorf("Spark resource is not supported by this provider; use AnalyticsService instead")
}
