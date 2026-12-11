package test

import (
	"sync"
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/zillow/zkafka/v3"
)

func TestWriter_Write_LifecycleHooksCalled(t *testing.T) {
	ctx := t.Context()

	lhMtx := sync.Mutex{}
	lhState := FakeLifecycleState{
		numCalls: map[string]int{},
	}
	lh := NewFakeLifecycleHooks(&lhMtx, &lhState)

	mc, err := kafka.NewMockCluster(1)
	require.NoError(t, err)
	t.Cleanup(mc.Close)
	topic := "topic-" + uuid.NewString()
	require.NoError(t, mc.CreateTopic(topic, 1, 1))

	client := zkafka.NewClient(zkafka.Config{BootstrapServers: []string{mc.BootstrapServers()}},
		zkafka.WithClientLogger(stdLogger{}),
		zkafka.WithClientLifecycleHooks(lh),
	)
	defer func() { _ = client.Close() }()

	writer, err := client.Writer(ctx, zkafka.ProducerTopicConfig{
		ClientID: "writer",
		Topic:    topic,
	})
	require.NoError(t, err)

	msg := Msg{Val: "1"}
	_, err = writer.Write(ctx, msg)
	require.NoError(t, err)

	require.Equal(t, 0, lhState.numCalls["pre-processing"])
	require.Equal(t, 0, lhState.numCalls["post-processing"])
	require.Equal(t, 1, lhState.numCalls["post-ack"])
	require.Equal(t, 1, lhState.numCalls["pre-write"])
}
