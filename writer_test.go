package zkafka

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
)

func TestWriter_Write(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		value   any
		want    Response
		wantErr bool
	}{
		{
			name:  "compatible message type",
			value: "1",
			want:  Response{Partition: 0, Offset: 0},
		},
		{
			name:    "incompatible message type",
			value:   5,
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mc := newMockCluster(t)
			w, err := newMockClusterClient(t, mc).Writer(t.Context(), ProducerTopicConfig{
				ClientID:  "writer",
				Topic:     newMockTopic(t, mc, 1),
				Marshaler: FromFormatter(stringFormatter{}),
			})
			require.NoError(t, err)

			got, err := w.Write(t.Context(), tt.value)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestWriter_Write_NoMarshalerReturnsError(t *testing.T) {
	w := &KWriter{logger: NoopLogger{}}

	_, err := w.Write(t.Context(), "1")

	require.ErrorContains(t, err, "no marshaler configured for writer")
}

func TestWriter_WriteKey(t *testing.T) {
	t.Parallel()
	contextWithSpan, _ := otel.GetTracerProvider().Tracer("").Start(t.Context(), "sdf")
	tests := []struct {
		name string
		ctx  context.Context
	}{
		{name: "valid keyValPairs", ctx: t.Context()},
		{name: "valid keyValPairs with partition spanning context", ctx: contextWithSpan},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			mc := newMockCluster(t)
			w, err := newMockClusterClient(t, mc).Writer(t.Context(), ProducerTopicConfig{
				ClientID:  "writer",
				Topic:     newMockTopic(t, mc, 1),
				Marshaler: FromFormatter(stringFormatter{}),
			})
			require.NoError(t, err)

			got, err := w.WriteKey(tt.ctx, "key1", "msg1")

			require.NoError(t, err)
			require.Equal(t, Response{Partition: 0, Offset: 0}, got)
		})
	}
}

// TestWriter_WriteKeyReturnsImmediateError given a writer is used to try and produce a message
// when the producer returns an immediate error (as opposed) to on the channel
// then the error is bubbled up
//
// It was noticed, that there was a possible deadlock that occurred when the quick error was returned. This test assures that's
// no longer the behavior and the error is bubbled up. librdkafka rejects a message larger than message.max.bytes
// (1MB by default) synchronously.
func TestWriter_WriteKeyReturnsImmediateError(t *testing.T) {
	t.Parallel()
	mc := newMockCluster(t)
	w, err := newMockClusterClient(t, mc).Writer(t.Context(), ProducerTopicConfig{
		ClientID:  "writer",
		Topic:     newMockTopic(t, mc, 1),
		Marshaler: FromFormatter(stringFormatter{}),
	})
	require.NoError(t, err)

	_, err = w.WriteKey(t.Context(), "key", strings.Repeat("x", 2_000_000))

	require.ErrorContains(t, err, "error writing message")
}

func TestWriter_WritesMetrics(t *testing.T) {
	t.Parallel()
	th := testLifecycleHooks{}
	hooks := LifecycleHooks{
		PreProcessing: func(ctx context.Context, meta LifecyclePreProcessingMeta) (context.Context, error) {
			return th.PreProcessing(ctx, meta)
		},
		PostProcessing: func(ctx context.Context, meta LifecyclePostProcessingMeta) error {
			return th.PostProcessing(ctx, meta)
		},
		PostAck: func(ctx context.Context, meta LifecyclePostAckMeta) error {
			return th.PostAck(ctx, meta)
		},
	}
	mc := newMockCluster(t)
	topic := newMockTopic(t, mc, 1)
	wr, err := newMockClusterClient(t, mc, WithClientLifecycleHooks(hooks)).Writer(t.Context(), ProducerTopicConfig{
		ClientID:  "writer",
		Topic:     topic,
		Marshaler: FromFormatter(stringFormatter{}),
	})
	require.NoError(t, err)

	_, err = wr.WriteKey(t.Context(), "apple", "mango")
	require.NoError(t, err)

	// Pre- and Post-Processing are covered in read tests.  We are testing writes here.
	require.Len(t, th.preProMeta, 0)
	require.Len(t, th.postProMeta, 0)
	require.Len(t, th.postAckMeta, 1)
	require.Equal(t, topic, th.postAckMeta[0].Topic)
}

// TestWriter_Write_DeliveryFailureReturnsError asserts an error reported on the delivery channel (here a message
// timing out because the only broker is down) is returned from Write.
func TestWriter_Write_DeliveryFailureReturnsError(t *testing.T) {
	t.Parallel()
	mc := newMockCluster(t)
	topic := newMockTopic(t, mc, 1)
	require.NoError(t, mc.SetBrokerDown(1))
	w, err := newMockClusterClient(t, mc).Writer(t.Context(), ProducerTopicConfig{
		ClientID:        "writer",
		Topic:           topic,
		Marshaler:       FromFormatter(stringFormatter{}),
		AdditionalProps: map[string]any{"message.timeout.ms": 200},
	})
	require.NoError(t, err)

	got, err := w.Write(t.Context(), "mgs2")

	require.ErrorContains(t, err, "failed to produce kafka message")
	require.Equal(t, Response{}, got)
}

func TestWriter_PreWriteLifecycleHookCanAugmentHeaders(t *testing.T) {
	t.Parallel()
	hooks := LifecycleHooks{
		PreWrite: func(ctx context.Context, meta LifecyclePreWriteMeta) (LifecyclePreWriteResp, error) {
			return LifecyclePreWriteResp{
				Headers: map[string][]byte{
					"hello": []byte("world"),
				},
			}, nil
		},
	}
	mc := newMockCluster(t)
	topic := newMockTopic(t, mc, 1)
	client := newMockClusterClient(t, mc, WithClientLifecycleHooks(hooks))
	wr, err := client.Writer(t.Context(), ProducerTopicConfig{
		ClientID:  "writer",
		Topic:     topic,
		Marshaler: FromFormatter(stringFormatter{}),
	})
	require.NoError(t, err)

	_, err = wr.WriteKey(t.Context(), "apple", "mango")
	require.NoError(t, err)

	r, err := client.Reader(t.Context(), mockReaderConfig(topic))
	require.NoError(t, err)
	require.Equal(t, []byte("world"), readOne(t, r).Headers["hello"])
}

func TestWriter_WithHeadersWriteOptionCanAugmentHeaders(t *testing.T) {
	t.Parallel()
	mc := newMockCluster(t)
	topic := newMockTopic(t, mc, 1)
	client := newMockClusterClient(t, mc)
	wr, err := client.Writer(t.Context(), ProducerTopicConfig{
		ClientID:  "writer",
		Topic:     topic,
		Marshaler: FromFormatter(stringFormatter{}),
	})
	require.NoError(t, err)

	_, err = wr.WriteKey(t.Context(), "apple", "mango", WithHeaders(map[string]string{
		"hello": "world",
	}))
	require.NoError(t, err)

	r, err := client.Reader(t.Context(), mockReaderConfig(topic))
	require.NoError(t, err)
	require.Equal(t, []byte("world"), readOne(t, r).Headers["hello"])
}

func Test_WithHeadersUpdatesOnConflict(t *testing.T) {
	defer recoverThenFail(t)

	opt := NewWriteSettings(WithHeaders(map[string]string{
		"abc": "def",
	}))
	msg := &kafka.Message{
		Headers: []kafka.Header{
			{
				Key:   "abc",
				Value: []byte("xxx"),
			},
		},
	}
	opt.apply(msg)
	require.Len(t, msg.Headers, 1)
	require.Equal(t, msg.Headers[0], kafka.Header{
		Key:   "abc",
		Value: []byte("def"),
	})
}

func TestWriter_PreWriteLifecycleHookErrorDoesntHaltProcessing(t *testing.T) {
	t.Parallel()
	hooks := LifecycleHooks{
		PreWrite: func(ctx context.Context, meta LifecyclePreWriteMeta) (LifecyclePreWriteResp, error) {
			return LifecyclePreWriteResp{}, errors.New("pre write hook")
		},
	}
	mc := newMockCluster(t)
	wr, err := newMockClusterClient(t, mc, WithClientLifecycleHooks(hooks)).Writer(t.Context(), ProducerTopicConfig{
		ClientID:  "writer",
		Topic:     newMockTopic(t, mc, 1),
		Marshaler: FromFormatter(stringFormatter{}),
	})
	require.NoError(t, err)

	_, err = wr.WriteKey(t.Context(), "apple", "mango")
	require.NoError(t, err)
}

func TestWriter_Close(t *testing.T) {
	t.Parallel()
	mc := newMockCluster(t)
	w, err := newMockClusterClient(t, mc).Writer(t.Context(), ProducerTopicConfig{
		ClientID: "writer",
		Topic:    newMockTopic(t, mc, 1),
	})
	require.NoError(t, err)

	w.Close()

	require.True(t, w.(*KWriter).isClosed, "KWriter.Close() should have been closed")
}

func Test_newWriter(t *testing.T) {
	defer recoverThenFail(t)
	tests := []struct {
		name        string
		conf        Config
		topicConfig ProducerTopicConfig
		wantErr     bool
	}{
		{
			name:        "custom formatter, no error. It is implied that user will supply marshaler later",
			conf:        Config{BootstrapServers: []string{"localhost:9092"}},
			topicConfig: ProducerTopicConfig{},
		},
		{
			name: "error from confluent producer constructor",
			conf: Config{BootstrapServers: []string{"localhost:9092"}},
			topicConfig: ProducerTopicConfig{
				AdditionalProps: map[string]any{"not.a.real.property": 1},
			},
			wantErr: true,
		},
		{
			name: "minimum config with marshaler",
			conf: Config{BootstrapServers: []string{"localhost:9092"}},
			topicConfig: ProducerTopicConfig{
				Marshaler: FromFormatter(stringFormatter{}),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer recoverThenFail(t)
			w, err := newWriter(writerArgs{
				cfg:              tt.conf,
				pCfg:             tt.topicConfig,
				producerProvider: defaultConfluentProducerProvider{}.NewProducer,
			})
			if tt.wantErr {
				require.Error(t, err, "expected error for newWriter()")
				return
			}
			require.NoError(t, err)
			require.NotNil(t, w, "worker should be initialized")
			w.Close()
		})
	}
}

func TestWriter_WithOptions(t *testing.T) {
	defer recoverThenFail(t)
	w := &KWriter{}
	require.Nil(t, w.marshaler, "expected nil marshaler")

	settings := WriterSettings{}
	opt := WriterOption(func(s *WriterSettings) { s.Marshaler = FromFormatter(stringFormatter{}) })
	opt(&settings)
	require.NotNil(t, settings.Marshaler, "expected non-nil marshaler")
}

func Test_writeAttributeCarrier_Set(t *testing.T) {
	defer recoverThenFail(t)
	km := kafka.Message{}
	c := kMsgCarrier{
		msg: &km,
	}
	c.Set("hello", "world")
	expected := kafka.Header{
		Key:   "hello",
		Value: []byte("world"),
	}
	assertEqual(t, km.Headers[0], expected)
}

// testLifecycle ...
type testLifecycleHooks struct {
	preProMeta  []LifecyclePreProcessingMeta
	postProMeta []LifecyclePostProcessingMeta
	postAckMeta []LifecyclePostAckMeta
}

func (l *testLifecycleHooks) PreProcessing(ctx context.Context, meta LifecyclePreProcessingMeta) (context.Context, error) {
	l.preProMeta = append(l.preProMeta, meta)
	return ctx, nil
}

func (l *testLifecycleHooks) PostProcessing(ctx context.Context, meta LifecyclePostProcessingMeta) error {
	l.postProMeta = append(l.postProMeta, meta)
	return nil
}

func (l *testLifecycleHooks) PostAck(ctx context.Context, meta LifecyclePostAckMeta) error {
	l.postAckMeta = append(l.postAckMeta, meta)
	return nil
}

func TestNewWriteSettings_MergesOptionsInOrderAndSkipsNil(t *testing.T) {
	// arrange
	first := WithHeaders(map[string]string{"a": "1", "b": "1"})
	second := WithHeaders(map[string]string{"b": "2"})

	// act
	got := NewWriteSettings(first, nil, second, WithHeaders(nil))

	// assert
	require.Equal(t, WriteSettings{Headers: map[string]string{"a": "1", "b": "2"}}, got)
}

func TestNewWriteSettings_NoOptions(t *testing.T) {
	// arrange
	var opts []WriteOption

	// act
	got := NewWriteSettings(opts...)

	// assert
	require.Equal(t, WriteSettings{}, got)
}
