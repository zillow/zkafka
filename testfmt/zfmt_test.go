package testfmt

import (
	"bytes"
	"context"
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

// newTestClient returns a client connected to an in-process mock cluster
// (https://github.com/confluentinc/confluent-kafka-go/blob/master/examples/mockcluster_example/mockcluster.go)
// holding topics.
func newTestClient(t *testing.T, topics ...string) *zkafka.Client {
	t.Helper()
	mc, err := kafka.NewMockCluster(1)
	require.NoError(t, err)
	t.Cleanup(mc.Close)
	for _, topic := range topics {
		require.NoError(t, mc.CreateTopic(topic, 1, 1))
	}
	client := zkafka.NewClient(zkafka.Config{BootstrapServers: []string{mc.BootstrapServers()}})
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	return client
}

// earliest makes a reader see messages written before it joined its group.
func earliest() map[string]any {
	return map[string]any{"auto.offset.reset": "earliest"}
}

// readOne reads until r returns a message. The first read waits out the mock cluster's ~3s initial rebalance delay.
func readOne(t *testing.T, r zkafka.Reader) *zkafka.Message {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		msg, err := r.Read(ctx)
		require.NoError(t, err)
		if msg != nil {
			return msg
		}
	}
	require.FailNow(t, "timed out waiting for a message")
	return nil
}

func TestZfmt_FromFormatter_RoundTripThroughClient(t *testing.T) {
	t.Parallel()

	t.Run("zfmtjson", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		client := newTestClient(t, "json-topic")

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
			ClientID:        "r-json",
			GroupID:         "g-json",
			AdditionalProps: earliest(),
			Topic:           "json-topic",
			Marshaler:       zkafka.FromFormatter(fmtr),
		})
		require.NoError(t, err)

		msg := readOne(t, r)

		var out sampleJSON
		require.NoError(t, msg.Decode(&out))
		require.Equal(t, in, out)
		msg.Done()
	})

	t.Run("zfmtproto_raw_base64_and_json", func(t *testing.T) {
		t.Parallel()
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
				t.Parallel()
				ctx := t.Context()
				client := newTestClient(t, "proto-topic")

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
					ClientID:        "r-proto-" + tc.name,
					GroupID:         "g-proto",
					AdditionalProps: earliest(),
					Topic:           "proto-topic",
					Marshaler:       zkafka.FromFormatter(tc.fmtr),
				})
				require.NoError(t, err)

				msg := readOne(t, r)

				out := &wrapperspb.StringValue{}
				require.NoError(t, msg.Decode(out))
				require.Equal(t, in.GetValue(), out.GetValue())
			})
		}
	})

	t.Run("zfmtbytes", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		client := newTestClient(t, "bytes-topic")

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
			ClientID:        "r-bytes",
			GroupID:         "g-bytes",
			AdditionalProps: earliest(),
			Topic:           "bytes-topic",
			Marshaler:       zkafka.FromFormatter(fmtr),
		})
		require.NoError(t, err)

		msg := readOne(t, r)

		var buf bytes.Buffer
		require.NoError(t, msg.Decode(&buf))
		require.Equal(t, "raw-bytes-payload", buf.String())
	})

	t.Run("zfmtavro_plain_and_schematized", func(t *testing.T) {
		t.Parallel()
		formatters := []struct {
			name string
			fmtr zkafka.Formatter
		}{
			{name: "plain", fmtr: zfmtavro.NewFormatter()},
			{name: "schematized", fmtr: zfmtavro.NewSchematizedFormatter(42)},
		}
		for _, tc := range formatters {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				ctx := t.Context()
				client := newTestClient(t, "avro-topic")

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
					ClientID:        "r-avro-" + tc.name,
					GroupID:         "g-avro",
					AdditionalProps: earliest(),
					Topic:           "avro-topic",
					Marshaler:       zkafka.FromFormatter(tc.fmtr),
				})
				require.NoError(t, err)

				msg := readOne(t, r)

				var out sampleAvroRecord
				require.NoError(t, msg.Decode(&out))
				require.Equal(t, in, out)
			})
		}
	})
}

func TestZfmt_MethodValueCallbacks_OverrideMarshalerAndWorkEndToEnd(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	client := newTestClient(t, "cb-topic")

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
			ClientID:        "r-cb",
			GroupID:         "g-cb",
			AdditionalProps: earliest(),
			Topic:           "cb-topic",
			Marshaler:       zkafka.FromFormatter(zfmtjson.Formatter{}),
			Unmarshal:       protoFmt.Unmarshal,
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
