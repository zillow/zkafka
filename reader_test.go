package zkafka

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// newMockClusterReader builds a KReader around a real confluent consumer pointed at mc, closed when the test ends.
func newMockClusterReader(t *testing.T, mc *kafka.MockCluster, topicConfig ConsumerTopicConfig, l Logger) *KReader {
	t.Helper()
	if topicConfig.ReadTimeoutMillis == nil {
		topicConfig.ReadTimeoutMillis = new(100)
	}
	if topicConfig.GroupID == "" {
		topicConfig.GroupID = "group-" + uuid.NewString()
	}
	r, err := newReader(readerArgs{
		cfg:              Config{BootstrapServers: []string{mc.BootstrapServers()}},
		cCfg:             topicConfig,
		consumerProvider: defaultConfluentConsumerProvider{}.NewConsumer,
		marshaler:        topicConfig.Marshaler,
		l:                l,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func TestReader_Read_TimeoutReturnsNilMessage(t *testing.T) {
	t.Parallel()
	mc := newMockCluster(t)
	r := newMockClusterReader(t, mc, ConsumerTopicConfig{Topic: newMockTopic(t, mc, 1)}, NoopLogger{})

	got, err := r.Read(t.Context())

	require.NoError(t, err, "expect no error to be returned on timeout")
	require.Nil(t, got, "expect a timeout to result in no read message")
}

func TestReader_Read(t *testing.T) {
	t.Parallel()
	mc := newMockCluster(t)
	topic := newMockTopic(t, mc, 1)
	client := newMockClusterClient(t, mc)
	w, err := client.Writer(t.Context(), ProducerTopicConfig{ClientID: "writer", Topic: topic, Marshaler: FromFormatter(stringFormatter{})})
	require.NoError(t, err)
	_, err = w.Write(t.Context(), "test")
	require.NoError(t, err)

	topicConfig := mockReaderConfig(topic)
	topicConfig.Marshaler = FromFormatter(stringFormatter{})
	r, err := client.Reader(t.Context(), topicConfig)
	require.NoError(t, err)

	got := readOne(t, r)

	require.NotNil(t, got.Marshaler, "message should have marshaler")
	require.Equal(t, "test", string(got.Value))
}

// TestReader_Read_Error asserts a non-retriable kafka error (the only broker being unreachable) is returned from Read.
func TestReader_Read_Error(t *testing.T) {
	t.Parallel()
	mc := newMockCluster(t)
	topic := newMockTopic(t, mc, 1)
	require.NoError(t, mc.SetBrokerDown(1))
	r := newMockClusterReader(t, mc, ConsumerTopicConfig{
		Topic:           topic,
		AdditionalProps: map[string]any{"socket.connection.setup.timeout.ms": 1000},
	}, NoopLogger{})

	var err error
	require.Eventually(t, func() bool {
		_, err = r.Read(t.Context())
		return err != nil
	}, 20*time.Second, time.Millisecond)
	require.ErrorContains(t, err, "failed to read kafka message")
}

func TestReader_Read_SubscriberError(t *testing.T) {
	t.Parallel()
	mc := newMockCluster(t)
	// librdkafka rejects a subscription to an empty topic list
	r := newMockClusterReader(t, mc, ConsumerTopicConfig{}, NoopLogger{})

	_, err := r.Read(t.Context())

	require.Error(t, err, "expect an error to bubble up on Read because of subscribe error")
}

func TestReader_Read_CloseError(t *testing.T) {
	t.Parallel()
	mc := newMockCluster(t)
	r := newMockClusterReader(t, mc, ConsumerTopicConfig{Topic: "topic"}, NoopLogger{})
	// a confluent consumer can only be closed once
	require.NoError(t, r.consumer.Close())

	err := r.Close()

	require.ErrorContains(t, err, "failed to close kafka reader")
	require.True(t, r.isClosed)
}

func TestReader_ReadWhenConnectionIsClosed(t *testing.T) {
	t.Parallel()
	mc := newMockCluster(t)
	r := newMockClusterReader(t, mc, ConsumerTopicConfig{Topic: newMockTopic(t, mc, 1)}, NoopLogger{})

	require.NoError(t, r.Close())
	_, err := r.Read(t.Context())

	require.Error(t, err, "KReader.Read() message should return error due to connection lost")
}

func Test_newReader(t *testing.T) {
	defer recoverThenFail(t)
	tests := []struct {
		name        string
		conf        Config
		topicConfig ConsumerTopicConfig
		wantErr     bool
	}{
		{
			name:        "custom marshaler, no error. It is implied that user will supply marshaler later",
			conf:        Config{BootstrapServers: []string{"localhost:9092"}},
			topicConfig: ConsumerTopicConfig{},
		},
		{
			name: "error when creating NewConsumer",
			conf: Config{BootstrapServers: []string{"localhost:9092"}},
			topicConfig: ConsumerTopicConfig{
				AdditionalProps: map[string]any{"not.a.real.property": 1},
			},
			wantErr: true,
		},
		{
			name: "minimum config with marshaler",
			conf: Config{BootstrapServers: []string{"localhost:9092"}},
			topicConfig: ConsumerTopicConfig{
				Marshaler: FromFormatter(stringFormatter{}),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer recoverThenFail(t)
			r, err := newReader(readerArgs{
				cfg:              tt.conf,
				cCfg:             tt.topicConfig,
				consumerProvider: defaultConfluentConsumerProvider{}.NewConsumer,
				l:                &NoopLogger{},
			})
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			_ = r.Close() // errors for a consumer that never joined a group
		})
	}
}

func Test_ProcessMessage(t *testing.T) {
	t.Parallel()
	dupMessage := kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic:     new("test-topic"),
			Partition: 10,
			Offset:    99,
		},
	}
	l := mockLogger{}
	r := newMockClusterReader(t, newMockCluster(t), ConsumerTopicConfig{GroupID: "test-group", Topic: "test-topic"}, &l)

	got := r.mapMessage(t.Context(), dupMessage)

	require.Equal(t, got.Partition, dupMessage.TopicPartition.Partition)
	require.Equal(t, got.Offset, int64(dupMessage.TopicPartition.Offset))
	require.Empty(t, got.Key)
	require.Empty(t, l.InfoStr, "no info calls should have been called")
}

func Test_ProcessMultipleMessagesFromDifferentTopics_UpdatesInternalStateProperly(t *testing.T) {
	t.Parallel()
	topic1 := "test-topic1"
	topic2 := "test-topic2"
	msgs := []kafka.Message{
		{TopicPartition: kafka.TopicPartition{Topic: &topic1, Partition: 10, Offset: 99}},
		{TopicPartition: kafka.TopicPartition{Topic: &topic2, Partition: 5, Offset: 99}},
		{TopicPartition: kafka.TopicPartition{Topic: &topic2, Partition: 5, Offset: 100}},
	}
	r := newMockClusterReader(t, newMockCluster(t), ConsumerTopicConfig{GroupID: "test-group", Topic: topic1}, &mockLogger{})

	for _, msg := range msgs {
		got := r.mapMessage(t.Context(), msg)
		require.Equal(t, got.Partition, msg.TopicPartition.Partition)
		require.Equal(t, got.Offset, int64(msg.TopicPartition.Offset))
		require.Empty(t, got.Key)
	}

	require.Len(t, r.tCommitMgr.topicToCommitMgr, 2, "expected to have 2 managed topics")
}

// Test_ProcessMessage_StoreOffsetError asserts Done doesn't block or panic when the offset can't be stored, here because
// the consumer isn't assigned the message's partition.
func Test_ProcessMessage_StoreOffsetError(t *testing.T) {
	t.Parallel()
	dupMessage := kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic:     new("test-topic"),
			Partition: 10,
			Offset:    99,
		},
	}
	l := mockLogger{}
	r := newMockClusterReader(t, newMockCluster(t), ConsumerTopicConfig{GroupID: "test-group", Topic: "test-topic"}, &l)

	r.mapMessage(t.Context(), dupMessage).Done()

	// if we can't store the offset, we expect a log to be set with no other errors raised
	require.Len(t, l.ErrorStr, 1, "expected an error log on fail to store offsets")
}

// Test_ProcessMessage_SetError asserts Done stores the message's offset + 1, the offset the group resumes from.
func Test_ProcessMessage_SetError(t *testing.T) {
	t.Parallel()
	mc := newMockCluster(t)
	topic := newMockTopic(t, mc, 1)
	client := newMockClusterClient(t, mc)
	w, err := client.Writer(t.Context(), ProducerTopicConfig{ClientID: "writer", Topic: topic})
	require.NoError(t, err)
	_, err = w.Write(t.Context(), "test")
	require.NoError(t, err)
	r, err := client.Reader(t.Context(), mockReaderConfig(topic))
	require.NoError(t, err)

	msg := readOne(t, r)
	msg.Done()

	consumer := r.(*KReader).consumer.(*kafka.Consumer)
	_, err = consumer.Commit()
	require.NoError(t, err)
	committed, err := consumer.Committed([]kafka.TopicPartition{{Topic: &topic, Partition: msg.Partition}}, 5000)
	require.NoError(t, err)
	require.Len(t, committed, 1)
	require.Equal(t, kafka.Offset(msg.Offset+1), committed[0].Offset)
}

func TestReader_CloseCalledMultipleTimesDoesntOnlyTriesToCloseKafkaConsumerOnce(t *testing.T) {
	t.Parallel()
	// a confluent consumer errors if closed twice
	r := newMockClusterReader(t, newMockCluster(t), ConsumerTopicConfig{Topic: "topic"}, NoopLogger{})

	require.NoError(t, r.Close())
	require.NoError(t, r.Close())
}

func TestReader_Close(t *testing.T) {
	t.Parallel()
	r := newMockClusterReader(t, newMockCluster(t), ConsumerTopicConfig{Topic: "topic"}, NoopLogger{})

	require.NoError(t, r.Close())
	require.True(t, r.isClosed, "KReader.Close() should have been closed")
}

// assignmentLostConsumer is a kafkaConsumer whose only usable method is AssignmentLost: a mock cluster can't lose a
// consumer's assignment on demand.
type assignmentLostConsumer struct {
	kafkaConsumer
	lost  bool
	calls int
}

func (c *assignmentLostConsumer) AssignmentLost() bool {
	c.calls++
	return c.lost
}

func TestKReader_getRebalanceCb_RevokedPartitionsWhenAssignedLostDoesntErrorDuringStandardExecution(t *testing.T) {
	consumer := &assignmentLostConsumer{lost: true}
	r := &KReader{consumer: consumer, logger: NoopLogger{}}

	err := r.getRebalanceCb()(nil, kafka.RevokedPartitions{})

	require.NoError(t, err)
	require.Equal(t, 1, consumer.calls)
}

func TestKReader_getRebalanceCb_RevokedPartitionsWhenAssignedNotLostDoesntErrorDuringStandardExecution(t *testing.T) {
	consumer := &assignmentLostConsumer{lost: false}
	r := &KReader{consumer: consumer, logger: NoopLogger{}}

	err := r.getRebalanceCb()(nil, kafka.RevokedPartitions{})

	require.NoError(t, err)
	require.Equal(t, 1, consumer.calls)
}

func TestKReader_getRebalanceCb_RecognizedKafkaErrorOccursDuringNonRebalanceCbEvent(t *testing.T) {
	consumer := &assignmentLostConsumer{}
	r := &KReader{consumer: consumer, logger: NoopLogger{}}

	err := r.getRebalanceCb()(nil, kafka.PartitionEOF{})

	require.NoError(t, err)
	require.Zero(t, consumer.calls)
}

func Test_getTopics(t *testing.T) {
	defer recoverThenFail(t)
	type args struct {
		partitions []kafka.TopicPartition
	}
	tests := []struct {
		name string
		args args
		want []string
	}{
		{
			name: "ignore_nil_topic_names",
			args: args{
				[]kafka.TopicPartition{
					{
						Topic: nil,
					},
					{
						Topic: new("a"),
					},
					{
						Topic: new("b"),
					},
				},
			},
			want: []string{"a", "b"},
		},
		{
			name: "handle_nil_slice",
			args: args{
				partitions: nil,
			},
			want: []string{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := getTopics(tt.args.partitions)
			require.ElementsMatch(t, tt.want, got)
		})
	}
}

type mockLogger struct {
	ErrorStr  []string
	InfoStr   []string
	WarnStr   []string
	DPanicStr []string
}

func (m *mockLogger) Debugw(_ context.Context, _ string, _ ...any) {
}

func (m *mockLogger) Infow(_ context.Context, msg string, keysAndValues ...any) {
	m.InfoStr = append(m.InfoStr, fmt.Sprint(msg, keysAndValues))
}

func (m *mockLogger) Warnw(_ context.Context, msg string, keysAndValues ...any) {
	m.WarnStr = append(m.WarnStr, fmt.Sprint(msg, keysAndValues))
}

func (m *mockLogger) Errorw(_ context.Context, msg string, keysAndValues ...any) {
	m.ErrorStr = append(m.ErrorStr, fmt.Sprint(msg, keysAndValues))
}
