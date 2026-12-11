package zkafka

import (
	"context"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// newMockCluster starts an in-process librdkafka mock broker
// (https://github.com/confluentinc/confluent-kafka-go/blob/master/examples/mockcluster_example/mockcluster.go)
// that is closed when the test ends.
func newMockCluster(t *testing.T) *kafka.MockCluster {
	t.Helper()
	mc, err := kafka.NewMockCluster(1)
	require.NoError(t, err)
	t.Cleanup(mc.Close)
	return mc
}

// newMockTopic creates a uniquely named topic on mc.
func newMockTopic(t *testing.T, mc *kafka.MockCluster, partitions int) string {
	t.Helper()
	topic := "topic-" + uuid.NewString()
	require.NoError(t, mc.CreateTopic(topic, partitions, 1))
	return topic
}

// newMockClusterClient returns a Client connected to mc, closed when the test ends (before mc is).
func newMockClusterClient(t *testing.T, mc *kafka.MockCluster, opts ...ClientOption) *Client {
	t.Helper()
	c := NewClient(Config{BootstrapServers: []string{mc.BootstrapServers()}}, opts...)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	return c
}

// mockReaderConfig is a consumer config with a unique client and group which reads topic from the beginning, so it
// sees messages written before it joined.
func mockReaderConfig(topic string) ConsumerTopicConfig {
	return ConsumerTopicConfig{
		ClientID:        "reader-" + uuid.NewString(),
		GroupID:         "group-" + uuid.NewString(),
		Topic:           topic,
		AdditionalProps: map[string]any{"auto.offset.reset": "earliest"},
	}
}

// readOne reads until r returns a message. The first read on the mock cluster waits out its ~3s initial rebalance delay.
func readOne(t *testing.T, r Reader) *Message {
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
