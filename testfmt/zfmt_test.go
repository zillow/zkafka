package testfmt

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/heetch/avro/avrotypegen"
	"github.com/stretchr/testify/require"
	"github.com/zillow/zfmt/zfmtavro"
	"github.com/zillow/zfmt/zfmtbytes"
	"github.com/zillow/zfmt/zfmtjson"
	"github.com/zillow/zfmt/zfmtproto"
	"github.com/zillow/zkafka/v3"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// Compile-time assertions that every zfmt formatter satisfies zkafka.Formatter.
var (
	_ zkafka.Formatter = zfmtjson.Formatter{}
	_ zkafka.Formatter = zfmtproto.RawFormatter{}
	_ zkafka.Formatter = zfmtproto.Base64Formatter{}
	_ zkafka.Formatter = zfmtproto.JSONFormatter{}
	_ zkafka.Formatter = zfmtbytes.Formatter{}
	_ zkafka.Formatter = zfmtavro.Formatter{}
	_ zkafka.Formatter = zfmtavro.SchematizedFormatter{}
)

type sampleJSON struct {
	Name string `json:"name"`
	Age  int    `json:"age"`
}

type sampleAvroRecord struct {
	ID    string `json:"id"`
	Count int64  `json:"count"`
}

func (sampleAvroRecord) AvroRecord() avrotypegen.RecordInfo {
	return avrotypegen.RecordInfo{
		Schema: `{"type":"record","name":"Sample","namespace":"testfmt","fields":[{"name":"id","type":"string"},{"name":"count","type":"long"}]}`,
		Required: []bool{
			0: true,
			1: true,
		},
	}
}

// inMemoryBroker connects a zkafka Writer to a zkafka Reader in memory without needing a live broker.
type inMemoryBroker struct {
	mu   sync.Mutex
	msgs []*kafka.Message
}

func (b *inMemoryBroker) Produce(msg *kafka.Message, deliveryChan chan kafka.Event) error {
	b.mu.Lock()
	copied := *msg
	copied.TopicPartition.Partition = 0
	copied.TopicPartition.Offset = kafka.Offset(len(b.msgs))
	b.msgs = append(b.msgs, &copied)
	b.mu.Unlock()

	go func() {
		deliveryChan <- &copied
	}()
	return nil
}

func (b *inMemoryBroker) Close() {}

type inMemoryConsumer struct {
	broker *inMemoryBroker
	idx    int
}

func (c *inMemoryConsumer) SubscribeTopics([]string, kafka.RebalanceCb) error { return nil }
func (c *inMemoryConsumer) Commit() ([]kafka.TopicPartition, error)           { return nil, nil }
func (c *inMemoryConsumer) StoreOffsets(offsets []kafka.TopicPartition) ([]kafka.TopicPartition, error) {
	return offsets, nil
}
func (c *inMemoryConsumer) Close() error                               { return nil }
func (c *inMemoryConsumer) Assignment() ([]kafka.TopicPartition, error) { return nil, nil }
func (c *inMemoryConsumer) AssignmentLost() bool                       { return false }
func (c *inMemoryConsumer) ReadMessage(time.Duration) (*kafka.Message, error) {
	c.broker.mu.Lock()
	defer c.broker.mu.Unlock()
	if c.idx >= len(c.broker.msgs) {
		return nil, kafka.NewError(kafka.ErrTimedOut, "timed out", false)
	}
	msg := c.broker.msgs[c.idx]
	c.idx++
	return msg, nil
}

func newTestClient(broker *inMemoryBroker) *zkafka.Client {
	return zkafka.NewClient(
		zkafka.Config{BootstrapServers: []string{"inmemory:9092"}},
		zkafka.WithProducerProvider(func(map[string]any) (zkafka.KafkaProducer, error) {
			return broker, nil
		}),
		zkafka.WithConsumerProvider(func(map[string]any) (zkafka.KafkaConsumer, error) {
			return &inMemoryConsumer{broker: broker}, nil
		}),
	)
}

func TestZfmt_FromFormatter_RoundTripThroughClient(t *testing.T) {
	ctx := t.Context()

	t.Run("zfmtjson", func(t *testing.T) {
		broker := &inMemoryBroker{}
		client := newTestClient(broker)
		defer func() { require.NoError(t, client.Close()) }()

		fmtr := zfmtjson.Formatter{}
		w, err := client.Writer(ctx, zkafka.ProducerTopicConfig{
			ClientID:  "w-json",
			Topic:     "json-topic",
			Marshaler: zkafka.FromFormatter(fmtr),
		})
		require.NoError(t, err)

		in := sampleJSON{Name: "alice", Age: 34}
		_, err = w.WriteKey(ctx, "k1", in)
		require.NoError(t, err)

		r, err := client.Reader(ctx, zkafka.ConsumerTopicConfig{
			ClientID:  "r-json",
			GroupID:   "g-json",
			Topic:     "json-topic",
			Marshaler: zkafka.FromFormatter(fmtr),
		})
		require.NoError(t, err)

		msg, err := r.Read(ctx)
		require.NoError(t, err)
		require.NotNil(t, msg)

		var out sampleJSON
		require.NoError(t, msg.Decode(&out))
		require.Equal(t, in, out)
		msg.Done()
	})

	t.Run("zfmtproto_raw_base64_and_json", func(t *testing.T) {
		formatters := []struct {
			name string
			fmtr zkafka.Formatter
		}{
			{name: "raw", fmtr: zfmtproto.RawFormatter{}},
			{name: "base64", fmtr: zfmtproto.Base64Formatter{}},
			{name: "json", fmtr: zfmtproto.JSONFormatter{}},
		}
		for _, tc := range formatters {
			t.Run(tc.name, func(t *testing.T) {
				broker := &inMemoryBroker{}
				client := newTestClient(broker)
				defer func() { require.NoError(t, client.Close()) }()

				w, err := client.Writer(ctx, zkafka.ProducerTopicConfig{
					ClientID:  "w-proto-" + tc.name,
					Topic:     "proto-topic",
					Marshaler: zkafka.FromFormatter(tc.fmtr),
				})
				require.NoError(t, err)

				in := wrapperspb.String("hello-" + tc.name)
				_, err = w.Write(ctx, in)
				require.NoError(t, err)

				r, err := client.Reader(ctx, zkafka.ConsumerTopicConfig{
					ClientID:  "r-proto-" + tc.name,
					GroupID:   "g-proto",
					Topic:     "proto-topic",
					Marshaler: zkafka.FromFormatter(tc.fmtr),
				})
				require.NoError(t, err)

				msg, err := r.Read(ctx)
				require.NoError(t, err)
				require.NotNil(t, msg)

				out := &wrapperspb.StringValue{}
				require.NoError(t, msg.Decode(out))
				require.Equal(t, in.GetValue(), out.GetValue())
			})
		}
	})

	t.Run("zfmtbytes", func(t *testing.T) {
		broker := &inMemoryBroker{}
		client := newTestClient(broker)
		defer func() { require.NoError(t, client.Close()) }()

		fmtr := zfmtbytes.Formatter{}
		w, err := client.Writer(ctx, zkafka.ProducerTopicConfig{
			ClientID:  "w-bytes",
			Topic:     "bytes-topic",
			Marshaler: zkafka.FromFormatter(fmtr),
		})
		require.NoError(t, err)

		_, err = w.Write(ctx, "raw-bytes-payload")
		require.NoError(t, err)

		r, err := client.Reader(ctx, zkafka.ConsumerTopicConfig{
			ClientID:  "r-bytes",
			GroupID:   "g-bytes",
			Topic:     "bytes-topic",
			Marshaler: zkafka.FromFormatter(fmtr),
		})
		require.NoError(t, err)

		msg, err := r.Read(ctx)
		require.NoError(t, err)
		require.NotNil(t, msg)

		var buf bytes.Buffer
		require.NoError(t, msg.Decode(&buf))
		require.Equal(t, "raw-bytes-payload", buf.String())
	})

	t.Run("zfmtavro_plain_and_schematized", func(t *testing.T) {
		formatters := []struct {
			name string
			fmtr zkafka.Formatter
		}{
			{name: "plain", fmtr: zfmtavro.NewFormatter()},
			{name: "schematized", fmtr: zfmtavro.NewSchematizedFormatter(42)},
		}
		for _, tc := range formatters {
			t.Run(tc.name, func(t *testing.T) {
				broker := &inMemoryBroker{}
				client := newTestClient(broker)
				defer func() { require.NoError(t, client.Close()) }()

				w, err := client.Writer(ctx, zkafka.ProducerTopicConfig{
					ClientID:  "w-avro-" + tc.name,
					Topic:     "avro-topic",
					Marshaler: zkafka.FromFormatter(tc.fmtr),
				})
				require.NoError(t, err)

				in := sampleAvroRecord{ID: "rec-1", Count: 99}
				_, err = w.Write(ctx, in)
				require.NoError(t, err)

				r, err := client.Reader(ctx, zkafka.ConsumerTopicConfig{
					ClientID:  "r-avro-" + tc.name,
					GroupID:   "g-avro",
					Topic:     "avro-topic",
					Marshaler: zkafka.FromFormatter(tc.fmtr),
				})
				require.NoError(t, err)

				msg, err := r.Read(ctx)
				require.NoError(t, err)
				require.NotNil(t, msg)

				var out sampleAvroRecord
				require.NoError(t, msg.Decode(&out))
				require.Equal(t, in, out)
			})
		}
	})
}

func TestZfmt_MethodValueCallbacks_OverrideMarshalerAndWorkEndToEnd(t *testing.T) {
	ctx := t.Context()
	broker := &inMemoryBroker{}
	client := newTestClient(broker)
	defer func() { require.NoError(t, client.Close()) }()

	protoFmt := zfmtproto.RawFormatter{}

	// Pass Marshal / Unmarshal directly as method values (precedence: callback > Marshaler > JSON).
	// Even though Marshaler is set to JSON, the protobuf callbacks must win.
	w, err := client.Writer(ctx, zkafka.ProducerTopicConfig{
		ClientID:  "w-cb",
		Topic:     "cb-topic",
		Marshaler: zkafka.FromFormatter(zfmtjson.Formatter{}),
		Marshal:   protoFmt.Marshal,
	})
	require.NoError(t, err)

	in, err := structpb.NewStruct(map[string]any{"service": "zkafka", "v": 3})
	require.NoError(t, err)
	_, err = w.WriteKey(ctx, "key-1", in)
	require.NoError(t, err)

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var decoded *structpb.Struct
	wf := zkafka.NewWorkFactory(client)
	work, err := wf.CreateWithFunc(
		zkafka.ConsumerTopicConfig{
			ClientID:  "r-cb",
			GroupID:   "g-cb",
			Topic:     "cb-topic",
			Marshaler: zkafka.FromFormatter(zfmtjson.Formatter{}),
			Unmarshal: protoFmt.Unmarshal,
		},
		func(_ context.Context, msg *zkafka.Message) error {
			defer cancel()
			out := &structpb.Struct{}
			if err := msg.Decode(out); err != nil {
				return err
			}
			decoded = out
			return nil
		},
	)
	require.NoError(t, err)

	require.NoError(t, work.Run(workCtx, nil))
	require.NotNil(t, decoded)
	require.Equal(t, "zkafka", decoded.AsMap()["service"])
	require.Equal(t, float64(3), decoded.AsMap()["v"])
}
