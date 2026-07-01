package analyticsservice

import (
	"context"
	"fmt"
	"log"
	"os"

	analyticsservicepb "github.com/nitrictech/nitric/core/pkg/proto/analyticsservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type AnalyticsServiceServer struct {
	analyticsservicepb.UnimplementedAnalyticsServiceServer
	sparkStreamingAddr string
}

func New() (*AnalyticsServiceServer, error) {
	addr := os.Getenv("SPARK_STREAMING_ADDR")
	if addr == "" {
		log.Println("[AnalyticsService] SPARK_STREAMING_ADDR not set, Execute calls will fail")
	}
	return &AnalyticsServiceServer{
		sparkStreamingAddr: addr,
	}, nil
}

func (s *AnalyticsServiceServer) Execute(ctx context.Context, req *analyticsservicepb.ExecuteRequest) (*analyticsservicepb.ExecuteResponse, error) {
    subgraph := req.GetSubgraph()
    fmt.Printf("  - Subgraph: %s, ResourceNodes: %d, StepNodes: %d\n",
        subgraph.GetName(), len(subgraph.GetResourceNodes()), len(subgraph.GetStepNodes()))

    if req.GetHints() != nil {
        fmt.Printf("  - Hints: EnginePref=%s, Watermarks=%v\n",
            req.GetHints().GetEngine().String(),
            req.GetHints().GetWatermarks())
    }


	
	if s.sparkStreamingAddr == "" {
		return nil, fmt.Errorf("SPARK_STREAMING_ADDR is not set")
	}

	conn, err := grpc.DialContext(ctx, s.sparkStreamingAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to spark streaming server at %s: %w",
			s.sparkStreamingAddr, err)
	}
	defer conn.Close()

	// forward the pipeline and hints directly to the Spark execution service.
	// the proto messages are identical — no translation needed.
	sparkClient := analyticsservicepb.NewSparkStreamingExecutionServiceClient(conn)
	sparkResp, err := sparkClient.Execute(ctx, &analyticsservicepb.SparkStreamingExecuteRequest{
		Subgraph: req.GetSubgraph(),
		Hints: &analyticsservicepb.SparkStreamingHints{
			ShufflePartitions: req.GetHints().GetShufflePartitions(),
			Watermarks:        req.GetHints().GetWatermarks(),
			CheckpointBase:    req.GetHints().GetCheckpointBase(),
		},
	})
	if err != nil {
		return nil, fmt.Errorf("spark streaming execution failed: %w", err)
	}

	if sparkResp.GetError() != "" {
		return &analyticsservicepb.ExecuteResponse{
			Error: sparkResp.GetError(),
		}, nil
	}

	log.Printf("[Analytics] pipeline started, query_id: %s", sparkResp.GetQueryId())

	return &analyticsservicepb.ExecuteResponse{
		JobId: sparkResp.GetQueryId(),
	}, nil

}