package topic

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"sync"

	topicspb "github.com/nitrictech/nitric/core/pkg/proto/topics/v1"
	"github.com/nitrictech/nitric/core/pkg/workers/topics"
	"github.com/segmentio/kafka-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

// replayStream replays the already-consumed registration message back to
// SubscriberManager before handing off to the real stream.
type replayStream struct {
	topicspb.Subscriber_SubscribeServer
	first    *topicspb.ClientMessage
	replayed bool
}

func (r *replayStream) Recv() (*topicspb.ClientMessage, error) {
	if !r.replayed {
		r.replayed = true
		return r.first, nil
	}
	return r.Subscriber_SubscribeServer.Recv()
}

// KafkaTopicListener extends SubscriberManager with a Kafka consumer per topic.
type KafkaTopicListener struct {
	*topics.SubscriberManager
	kafkaAddr string
	consumers map[string]context.CancelFunc
	mu        sync.Mutex
}

var _ topics.SubscriptionRequestHandler = (*KafkaTopicListener)(nil)

func (l *KafkaTopicListener) Subscribe(stream topicspb.Subscriber_SubscribeServer) error {
	firstMsg, err := stream.Recv()
	if err != nil {
		return err
	}

	reg := firstMsg.GetRegistrationRequest()
	if reg == nil {
		return status.Error(codes.InvalidArgument, "first message must be a registration request")
	}

	l.ensureConsumer(reg.GetTopicName())

	return l.SubscriberManager.Subscribe(&replayStream{
		Subscriber_SubscribeServer: stream,
		first:                      firstMsg,
	})
}

func (l *KafkaTopicListener) ensureConsumer(topicName string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if _, running := l.consumers[topicName]; running {
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	l.consumers[topicName] = cancel

	go l.consume(ctx, topicName)
}

func (l *KafkaTopicListener) consume(ctx context.Context, topicName string) {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        []string{l.kafkaAddr},
		Topic:          topicName,
		GroupID:        "nitric-runtime-" + topicName,
		CommitInterval: 0,
	})
	defer r.Close()

	for {
		msg, err := r.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("[topic] kafka read error on topic %s: %v", topicName, err)
			return
		}

		var payload map[string]interface{}
		if err := json.Unmarshal(msg.Value, &payload); err != nil {
			log.Printf("[topic] failed to unmarshal message on topic %s: %v", topicName, err)
			if err := r.CommitMessages(ctx, msg); err != nil {
				log.Printf("[topic] commit error on topic %s: %v", topicName, err)
			}
			continue
		}

		structPayload, err := structpb.NewStruct(payload)
		if err != nil {
			log.Printf("[topic] failed to convert payload for topic %s: %v", topicName, err)
			if err := r.CommitMessages(ctx, msg); err != nil {
				log.Printf("[topic] commit error on topic %s: %v", topicName, err)
			}
			continue
		}

		if _, err = l.HandleRequest(&topicspb.ServerMessage{
			Content: &topicspb.ServerMessage_MessageRequest{
				MessageRequest: &topicspb.MessageRequest{
					TopicName: topicName,
					Message: &topicspb.TopicMessage{
						Content: &topicspb.TopicMessage_StructPayload{
							StructPayload: structPayload,
						},
					},
				},
			},
		}); err != nil {
			log.Printf("[topic] failed to forward message for topic %s: %v", topicName, err)
		}

		if err := r.CommitMessages(ctx, msg); err != nil {
			log.Printf("[topic] commit error on topic %s: %v", topicName, err)
		}
	}
}

// TopicsServer handles publishing to Kafka.
type TopicsServer struct {
	kafkaAddr string
}

var _ topicspb.TopicsServer = &TopicsServer{}

func (srv *TopicsServer) Publish(ctx context.Context, req *topicspb.TopicPublishRequest) (*topicspb.TopicPublishResponse, error) {
	payload := req.GetMessage().GetStructPayload().AsMap()

	jsonBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to marshal payload: %v", err)
	}

	w := &kafka.Writer{
		Addr:     kafka.TCP(srv.kafkaAddr),
		Topic:    req.TopicName,
		Balancer: &kafka.LeastBytes{},
	}
	defer w.Close()

	if err = w.WriteMessages(ctx, kafka.Message{Value: jsonBytes}); err != nil {
		return nil, status.Errorf(codes.Unavailable, "failed to write to kafka: %v", err)
	}

	return &topicspb.TopicPublishResponse{}, nil
}

func New() (*TopicsServer, *KafkaTopicListener) {
	kafkaAddr := os.Getenv("KAFKA_ADDRESS")
	if kafkaAddr == "" {
		kafkaAddr = "kafka-broker:9092"
	}

	publisher := &TopicsServer{kafkaAddr: kafkaAddr}
	listener := &KafkaTopicListener{
		SubscriberManager: topics.New(),
		kafkaAddr:         kafkaAddr,
		consumers:         make(map[string]context.CancelFunc),
	}

	return publisher, listener
}
