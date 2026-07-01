package deploy

import (
	"embed"
	"fmt"
	"os"
	"path/filepath"

	deploymentspb "github.com/nitrictech/nitric/core/pkg/proto/deployments/v1"
	"github.com/pulumi/pulumi-command/sdk/go/command/remote"
	"github.com/pulumi/pulumi/sdk/v3/go/pulumi"
)

//go:embed nitric-spark-batch-1.0.0.jar
var deployFiles embed.FS

const sparkImage1 = "apache/spark:3.5.0"

func (n *NitricCustomPulumiProvider) AnalyticsService(ctx *pulumi.Context, parent pulumi.Resource, name string, config *deploymentspb.AnalyticsService) error {
	if len(n.Connections) == 0 {
		return fmt.Errorf("provider connections not initialized")
	}

	masterConn := n.Connections[0]
	masterHost := n.config.Hosts[0].Host

	// Create the Ivy cache directory on the master 
	// Spark uses Ivy to download --packages from Maven Central.
	// Mounting a persistent host directory means packages are downloaded
	// once on first startup and reused on every subsequent restart.

	mkdirIvy, err := remote.NewCommand(ctx, name+"-mkdir-ivy", &remote.CommandArgs{
		Connection: masterConn,
		Create: pulumi.String(`
			mkdir -p /home/nitric/.ivy2/cache
			mkdir -p /home/nitric/.ivy2/jars
			sudo chmod -R 777 /home/nitric/.ivy2 || true
		`),
	}, pulumi.Parent(parent))
	if err != nil {
		return fmt.Errorf("failed to create ivy cache directory: %w", err)
	}


	// upload the app JAR to the master 
	// Only the app JAR needs to be uploaded — Spark downloads the Kafka
	// connector and all its transitive dependencies via --packages at startup.

	appJarBytes, err := deployFiles.ReadFile("nitric-spark-batch-1.0.0.jar")
	if err != nil {
		return fmt.Errorf("failed to read app JAR: %w", err)
	}

	tempAppJar := filepath.Join(os.TempDir(), name+"-nitric-spark-batch.jar")
	if err := os.WriteFile(tempAppJar, appJarBytes, 0644); err != nil {
		return fmt.Errorf("failed to write temp app JAR: %w", err)
	}

	appJarUpload, err := remote.NewCopyFile(ctx, name+"-upload-app-jar", &remote.CopyFileArgs{
		Connection: masterConn,
		LocalPath:  pulumi.String(tempAppJar),
		RemotePath: pulumi.String("/home/nitric/nitric-spark-batch.jar"),
	}, pulumi.DependsOn([]pulumi.Resource{mkdirIvy}), pulumi.Parent(parent))
	if err != nil {
		return fmt.Errorf("failed to upload app JAR: %w", err)
	}


	// Start the Spark Master 

	// Must be running before workers and before spark-submit.

	startMaster, err := remote.NewCommand(ctx, name+"-spark-master", &remote.CommandArgs{
		Connection: masterConn,
		Create: pulumi.Sprintf(`
			docker rm -f spark-master || true
			docker run -d \
			--name spark-master \
			--network host \
			--restart unless-stopped \
			-e SPARK_PUBLIC_DNS=%s \
			%s \
			/opt/spark/bin/spark-class \
			org.apache.spark.deploy.master.Master \
			--ip %s \
			--port 7077 \
			--webui-port 8080
		`, masterHost, sparkImage1, masterHost),
	}, pulumi.DependsOn([]pulumi.Resource{appJarUpload}), pulumi.Parent(parent))
	if err != nil {
		return fmt.Errorf("failed to start spark master: %w", err)
	}

	// Start workers 
	// Workers must register with the master before spark-submit connects,
	// otherwise the driver waits indefinitely for executors.


	var workerResources []pulumi.Resource

	for hi, hostConn := range n.Connections {
		for wi := 0; wi < int(1); wi++ {
			workerID := fmt.Sprintf("%s-worker-h%d-w%d", name, hi, wi)

			worker, err := remote.NewCommand(ctx, workerID, &remote.CommandArgs{
				Connection: hostConn,
				Create: pulumi.Sprintf(`
					docker rm -f %s || true
					docker run -d \
					--name %s \
					--network host \
					--restart unless-stopped \
					-e SPARK_PUBLIC_DNS=%s \
					%s \
					/opt/spark/bin/spark-class \
					org.apache.spark.deploy.worker.Worker \
					spark://%s:7077 \
					--ip %s \
					--cores %d \
					--memory %dg
				`,
					workerID,
					workerID,
					n.config.Hosts[hi].Host,
					sparkImage1,
					masterHost,
					n.config.Hosts[hi].Host,
					1,
					1,
				),
			}, pulumi.DependsOn([]pulumi.Resource{startMaster}), pulumi.Parent(parent))
			if err != nil {
				return fmt.Errorf("failed to start worker %s: %w", workerID, err)
			}

			workerResources = append(workerResources, worker)
		}
	}

	// submit the Spark application 
	// spark-submit runs in its own container acting as the Spark driver.

	submitDeps := append(workerResources, appJarUpload)

	_, err = remote.NewCommand(ctx, name+"-spark-submit", &remote.CommandArgs{
		Connection: masterConn,
		Create: pulumi.Sprintf(`
			docker rm -f spark-submit-job || true
			docker run -d \
			--name spark-submit-job \
			--network host \
			--restart unless-stopped \
			-e STREAM_SOURCE_HOST=%s \
			-e GRPC_PORT=50052 \
			-e SHUFFLE_PARTITIONS=20 \
			-v /home/nitric/nitric-spark-batch.jar:/opt/spark/app.jar \
			-v /home/nitric/.ivy2:/home/spark/.ivy2 \
			%s \
			/opt/spark/bin/spark-submit \
			--master local[*] \
			--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
			--exclude-packages org.slf4j:slf4j-api,org.scala-lang:scala-library,org.scala-lang.modules:scala-collection-compat_2.12 \
			--conf spark.driver.host=%s \
			--conf spark.driver.bindAddress=0.0.0.0 \
			--class io.nitric.spark.batch.SparkBatchMain \
			/opt/spark/app.jar
		`, masterHost, sparkImage1, masterHost),
	}, pulumi.DependsOn(submitDeps), pulumi.Parent(parent))
	if err != nil {
		return fmt.Errorf("failed to submit spark job: %w", err)
	}

	n.sparkBatchAddr = fmt.Sprintf("%s:50052", masterHost)

	// Export the gRPC address for the Go runtime to dial
	ctx.Export("spark_batch_grpc_"+name,
		pulumi.Sprintf("%s:50052", masterHost))

	return nil
}