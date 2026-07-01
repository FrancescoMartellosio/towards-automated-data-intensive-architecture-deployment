package keyvalue

import (
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/nitrictech/nitric-provider-template/custom-provider/runtime/resource"
	kvstorepb "github.com/nitrictech/nitric/core/pkg/proto/kvstore/v1"
	"google.golang.org/protobuf/types/known/structpb"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)


type KvStoreServer struct {
	// cluster is non-nil when KV_CLUSTER_ADDRS is set.
	cluster *redis.ClusterClient
	// stores is used in single-node mode.
	stores map[string]*redis.Client
}

var _ kvstorepb.KvStoreServer = &KvStoreServer{}

// redisKey returns the Redis key used for a given (store, doc-key) pair.
// In cluster mode the store name is prepended so all stores share one cluster.
func (s *KvStoreServer) redisKey(store, key string) string {
	if s.cluster != nil {
		return store + ":" + key
	}
	return key
}

func (s *KvStoreServer) clientFor(store string) (redis.Cmdable, error) {
	if s.cluster != nil {
		return s.cluster, nil
	}
	c, ok := s.stores[store]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "store %s not found", store)
	}
	return c, nil
}

func (s *KvStoreServer) GetValue(ctx context.Context, req *kvstorepb.KvStoreGetValueRequest) (*kvstorepb.KvStoreGetValueResponse, error) {
	client, err := s.clientFor(req.Ref.Store)
	if err != nil {
		return nil, err
	}

	key := s.redisKey(req.Ref.Store, req.Ref.Key)
	valMap, err := client.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "redis HGETALL error: %v", err)
	}

	if len(valMap) == 0 {
		exists, err := client.Exists(ctx, key).Result()
		if err != nil {
			return nil, status.Errorf(codes.Internal, "redis EXISTS error: %v", err)
		}
		if exists == 0 {
			return nil, status.Errorf(codes.NotFound, "key %s not found", req.Ref.Key)
		}
	}

	data := make(map[string]interface{}, len(valMap))
	for k, v := range valMap {
		data[k] = v
	}
	structData, err := structpb.NewStruct(data)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "structpb conversion error: %v", err)
	}

	return &kvstorepb.KvStoreGetValueResponse{
		Value: &kvstorepb.Value{
			Ref:     req.Ref,
			Content: structData,
		},
	}, nil
}

func (s *KvStoreServer) SetValue(ctx context.Context, req *kvstorepb.KvStoreSetValueRequest) (*kvstorepb.KvStoreSetValueResponse, error) {
	client, err := s.clientFor(req.Ref.Store)
	if err != nil {
		return nil, err
	}

	dataMap := req.Content.AsMap()
	if len(dataMap) == 0 {
		return nil, status.Error(codes.InvalidArgument, "cannot save an empty document")
	}

	key := s.redisKey(req.Ref.Store, req.Ref.Key)
	if err := client.HSet(ctx, key, dataMap).Err(); err != nil {
		return nil, status.Errorf(codes.Internal, "redis HSET error: %v", err)
	}

	return &kvstorepb.KvStoreSetValueResponse{}, nil
}

func (*KvStoreServer) DeleteKey(context.Context, *kvstorepb.KvStoreDeleteKeyRequest) (*kvstorepb.KvStoreDeleteKeyResponse, error) {
	return nil, status.Error(codes.Unimplemented, "Unimplemented")
}

func (*KvStoreServer) ScanKeys(*kvstorepb.KvStoreScanKeysRequest, kvstorepb.KvStore_ScanKeysServer) error {
	return status.New(codes.Unimplemented, "Unimplemented").Err()
}


func New(resolver *resource.DockerResourceResolver) (*KvStoreServer, error) {
	clusterAddrs := os.Getenv("KV_CLUSTER_ADDRS")
	if clusterAddrs != "" {
		return newClusterServer(clusterAddrs)
	}
	return newDockerServer(resolver)
}

func newClusterServer(addrsEnv string) (*KvStoreServer, error) {
	addrs := strings.Split(addrsEnv, ",")
	client := redis.NewClusterClient(&redis.ClusterOptions{
		Addrs: addrs,
	})

	// Redis Cluster may still be initialising when the service starts.
	// Retry for up to 60 s so a transient "not ready" doesn't permanently
	// break the KV plugin (server.go silently ignores the New() error).
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	for {
		_, err := client.Ping(ctx).Result()
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return nil, fmt.Errorf("timed out waiting for redis cluster at %s: %w", addrsEnv, err)
		}
		log.Printf("[keyvalue] redis cluster not ready, retrying… (%v)", err)
		time.Sleep(2 * time.Second)
	}

	log.Printf("[keyvalue] connected to Redis Cluster: %s", addrsEnv)
	return &KvStoreServer{cluster: client}, nil
}

func newDockerServer(resolver *resource.DockerResourceResolver) (*KvStoreServer, error) {
	ctx := context.Background()

	resources, err := resolver.GetResources(ctx, resource.DockerResource_KV)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve redis kvstore containers: %w", err)
	}
	if resources == nil {
		resources = map[string]resource.ResolvedResource{}
	}

	stores := make(map[string]*redis.Client, len(resources))
	for name := range resources {
		address := fmt.Sprintf("%s-redis:6379", name)
		client := redis.NewClient(&redis.Options{Addr: address})
		if _, err := client.Ping(ctx).Result(); err != nil {
			return nil, fmt.Errorf("failed to connect to redis for %s at %s: %w", name, address, err)
		}
		stores[name] = client
	}

	return &KvStoreServer{stores: stores}, nil
}
