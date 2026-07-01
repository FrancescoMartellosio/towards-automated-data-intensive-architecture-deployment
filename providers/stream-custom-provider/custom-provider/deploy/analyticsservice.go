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

//go:embed nitric-spark-streaming-1.0.0.jar
var deployFiles embed.FS

const sparkImage = "apache/spark:3.5.0"

func (n *NitricCustomPulumiProvider) AnalyticsService(ctx *pulumi.Context, parent pulumi.Resource, name string, config *deploymentspb.AnalyticsService) error {
	if len(n.Connections) == 0 {
		return fmt.Errorf("provider connections not initialized")
	}

	masterConn := n.Connections[0]
	masterHost := n.config.Hosts[0].Host
	sparkCfg := n.config.Spark

	//  Prepare Ivy cache directory on master 
	// Mounting a persistent host directory avoids re-downloading --packages
	// on every restart.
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

	// upload app JAR to master 

	appJarBytes, err := deployFiles.ReadFile("nitric-spark-streaming-1.0.0.jar")
	if err != nil {
		return fmt.Errorf("failed to read app JAR: %w", err)
	}

	tempAppJar := filepath.Join(os.TempDir(), name+"-nitric-spark-streaming.jar")
	if err := os.WriteFile(tempAppJar, appJarBytes, 0644); err != nil {
		return fmt.Errorf("failed to write temp app JAR: %w", err)
	}

	appJarUpload, err := remote.NewCopyFile(ctx, name+"-upload-app-jar", &remote.CopyFileArgs{
		Connection: masterConn,
		LocalPath:  pulumi.String(tempAppJar),
		RemotePath: pulumi.String("/home/nitric/nitric-spark-streaming.jar"),
	}, pulumi.DependsOn([]pulumi.Resource{mkdirIvy}), pulumi.Parent(parent))
	if err != nil {
		return fmt.Errorf("failed to upload app JAR: %w", err)
	}

	// start Spark Master ───────────────────────────────────────────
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
		`, masterHost, sparkImage, masterHost),
	}, pulumi.DependsOn([]pulumi.Resource{appJarUpload}), pulumi.Parent(parent))
	if err != nil {
		return fmt.Errorf("failed to start spark master: %w", err)
	}

	// start Spark Workers on every host 
	var workerResources []pulumi.Resource

	for hi, hostConn := range n.Connections {
		for wi := 0; wi < sparkCfg.WorkersPerHost; wi++ {
			workerID := fmt.Sprintf("%s-worker-h%d-w%d", name, hi, wi)

			startCmd := fmt.Sprintf(`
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
				sparkImage,
				masterHost,
				n.config.Hosts[hi].Host,
				sparkCfg.WorkerCores,
				sparkCfg.WorkerMemoryGB,
			)

			worker, err := remote.NewCommand(ctx, workerID, &remote.CommandArgs{
				Connection: hostConn,
				Create:     pulumi.String(startCmd),
			}, pulumi.DependsOn([]pulumi.Resource{startMaster}), pulumi.Parent(parent))
			if err != nil {
				return fmt.Errorf("failed to start worker %s: %w", workerID, err)
			}
			workerResources = append(workerResources, worker)
		}
	}

	//  submit the Spark application 
	submitDeps := append(workerResources, appJarUpload)

	submitCmd := fmt.Sprintf(`
		docker rm -f spark-submit-job || true
		docker run -d \
		--name spark-submit-job \
		--network host \
		--restart unless-stopped \
		-e STREAM_BOOTSTRAP_SERVERS=%s \
		-e STREAM_SOURCE_HOST=%s \
		-e STREAM_SOURCE_PORT=%d \
		-e GRPC_PORT=50051 \
		-e SHUFFLE_PARTITIONS=%d \
		-e KV_CLUSTER_ADDRS=%s \
		-e KV_STORE_HOST=%s \
		-e KV_STORE_PORT=%d \
		-e KV_STORE_PASSWORD= \
		-e KV_STORE_DB=0 \
		-v /home/nitric/nitric-spark-streaming.jar:/opt/spark/app.jar \
		-v /home/nitric/.ivy2:/home/spark/.ivy2 \
		%s \
		/opt/spark/bin/spark-submit \
		--master spark://%s:7077 \
		--deploy-mode client \
		--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
		--exclude-packages org.slf4j:slf4j-api,org.scala-lang:scala-library,org.scala-lang.modules:scala-collection-compat_2.12 \
		--conf spark.driver.host=%s \
		--conf spark.driver.bindAddress=0.0.0.0 \
		--conf spark.sql.shuffle.partitions=%d \
		--class io.nitric.spark.streaming.SparkStreamingMain \
		/opt/spark/app.jar
	`,
		n.kafkaBrokerAddrs,
		masterHost, kafkaPort,
		sparkCfg.ShufflePartitions,
		n.redisClusterAddrs,
		masterHost, redisPort,
		sparkImage,
		masterHost,
		masterHost,
		sparkCfg.ShufflePartitions,
	)

	_, err = remote.NewCommand(ctx, name+"-spark-submit", &remote.CommandArgs{
		Connection: masterConn,
		Create:     pulumi.String(submitCmd),
	}, pulumi.DependsOn(submitDeps), pulumi.Parent(parent))
	if err != nil {
		return fmt.Errorf("failed to submit spark job: %w", err)
	}

	n.sparkStreamingAddr = fmt.Sprintf("%s:50051", masterHost)
	ctx.Export("spark_streaming_grpc_"+name, pulumi.String(n.sparkStreamingAddr))

	return nil
}
