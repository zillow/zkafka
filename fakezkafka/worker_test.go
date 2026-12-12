package fakezkafka_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zillow/zkafka/v3"
	"github.com/zillow/zkafka/v3/fakezkafka"
)

type recordingProcessor struct {
	mu   sync.Mutex
	msgs []*zkafka.Message
}

func (p *recordingProcessor) Process(_ context.Context, msg *zkafka.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.msgs = append(p.msgs, msg)
	return nil
}

func (p *recordingProcessor) processed() []*zkafka.Message {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]*zkafka.Message(nil), p.msgs...)
}

// runWork runs a zkafka.Work against cp until the returned cancel is called. Cleanup cancels and waits for Run.
func runWork(t *testing.T, cp *fakezkafka.ClientProvider, cfg zkafka.ConsumerTopicConfig, p *recordingProcessor, opts ...zkafka.WorkOption) context.CancelFunc {
	t.Helper()
	work, err := zkafka.NewWorkFactory(cp).Create(cfg, p, opts...)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		assert.NoError(t, work.Run(ctx, nil))
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return cancel
}

func Test_ConsumersCanReadFromEarliestOffset(t *testing.T) {
	ctx := t.Context()
	cp := fakezkafka.NewClientProvider()
	cfg := earliest("topicX")

	writer, err := cp.Writer(ctx, zkafka.ProducerTopicConfig{ClientID: "123", Topic: cfg.Topic})
	require.NoError(t, err)

	resp, err := writer.Write(ctx, DummyMessage{A: "1"})
	require.NoError(t, err)
	require.Equal(t, zkafka.Response{Partition: 0, Offset: 0}, resp)

	resp, err = writer.WriteKey(ctx, uuid.NewString(), DummyMessage{A: "2"})
	require.NoError(t, err)
	require.Equal(t, zkafka.Response{Partition: 0, Offset: 1}, resp)

	p := &recordingProcessor{}
	runWork(t, cp, cfg, p)

	require.Eventually(t, func() bool {
		return cp.GroupOffset(ctx, cfg.Topic, cfg.GroupID) == 2
	}, 10*time.Second, time.Millisecond, "messages 0 and 1 were processed and marked done")
	require.Len(t, p.processed(), 2)
	require.Len(t, cp.TopicMessages(ctx, cfg.Topic), 2)
}

func Test_MultiTopicSubscription(t *testing.T) {
	ctx := t.Context()
	cp := fakezkafka.NewClientProvider()
	cfg := earliest("topicX")
	cfg.Topics = []string{"topicY", "topicZ"}

	for _, topic := range []string{"topicX", "topicZ"} {
		writer, err := cp.Writer(ctx, zkafka.ProducerTopicConfig{ClientID: "123", Topic: topic})
		require.NoError(t, err)
		_, err = writer.Write(ctx, DummyMessage{A: topic})
		require.NoError(t, err)
	}

	p := &recordingProcessor{}
	runWork(t, cp, cfg, p)

	require.Eventually(t, func() bool {
		return len(p.processed()) == 2
	}, 10*time.Second, time.Millisecond)
}

func Test_MultiTopicSubscription_LatestSkipsMessagesWrittenBeforeTheReader(t *testing.T) {
	ctx := t.Context()
	cp := fakezkafka.NewClientProvider()
	cfg := zkafka.ConsumerTopicConfig{
		ClientID:        "123",
		GroupID:         uuid.NewString(),
		Topic:           "topicX",
		Topics:          []string{"topicY", "topicZ"},
		AdditionalProps: map[string]any{"auto.offset.reset": "largest"},
	}

	writerZ, err := cp.Writer(ctx, zkafka.ProducerTopicConfig{ClientID: "123", Topic: "topicZ"})
	require.NoError(t, err)
	_, err = writerZ.Write(ctx, DummyMessage{A: "before"})
	require.NoError(t, err)

	writerY, err := cp.Writer(ctx, zkafka.ProducerTopicConfig{ClientID: "123", Topic: "topicY"})
	require.NoError(t, err)

	// PostFanout runs after the reader exists, so this write lands past its starting offset.
	once := sync.Once{}
	p := &recordingProcessor{}
	runWork(t, cp, cfg, p, zkafka.WithLifecycleHooks(zkafka.LifecycleHooks{
		PostFanout: func(ctx context.Context) {
			once.Do(func() {
				_, err := writerY.Write(ctx, DummyMessage{A: "after"})
				assert.NoError(t, err)
			})
		},
	}))

	require.Eventually(t, func() bool {
		return len(p.processed()) == 1
	}, 10*time.Second, time.Millisecond)
	require.Equal(t, "topicY", p.processed()[0].Topic)
	require.Equal(t, 0, cp.GroupOffset(ctx, "topicZ", cfg.GroupID))
}

func Test_NewGroupStart(t *testing.T) {
	testCases := []struct {
		name                     string
		autoOffsetReset          string
		expectedMessageReadCount int
	}{
		{name: "start-at-beginning", autoOffsetReset: "smallest", expectedMessageReadCount: 2},
		{name: "start-at-end", autoOffsetReset: "largest", expectedMessageReadCount: 1},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cp := fakezkafka.NewClientProvider()
			cfg := zkafka.ConsumerTopicConfig{
				ClientID:        "123",
				GroupID:         uuid.NewString(),
				Topic:           "topicX",
				AdditionalProps: map[string]any{"auto.offset.reset": tc.autoOffsetReset},
			}

			writer, err := cp.Writer(ctx, zkafka.ProducerTopicConfig{ClientID: "123", Topic: cfg.Topic})
			require.NoError(t, err)
			_, err = writer.Write(ctx, DummyMessage{A: "1"})
			require.NoError(t, err)

			once := sync.Once{}
			p := &recordingProcessor{}
			runWork(t, cp, cfg, p, zkafka.WithLifecycleHooks(zkafka.LifecycleHooks{
				PostFanout: func(ctx context.Context) {
					once.Do(func() {
						_, err := writer.Write(ctx, DummyMessage{A: "2"})
						assert.NoError(t, err)
					})
				},
			}))

			require.Eventually(t, func() bool {
				return cp.GroupOffset(ctx, cfg.Topic, cfg.GroupID) == 2
			}, 10*time.Second, time.Millisecond)
			require.Len(t, p.processed(), tc.expectedMessageReadCount)
		})
	}
}
