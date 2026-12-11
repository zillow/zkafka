package zkafka

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"golang.org/x/sync/errgroup"
)

func TestWork_processTimeoutMillis(t *testing.T) {
	defer recoverThenFail(t)
	type fields struct {
		topicConfig ConsumerTopicConfig
	}
	tests := []struct {
		name   string
		fields fields
		want   time.Duration
	}{
		{
			// this case shouldn't happen as zkafka should set a default when this field is nil. But for completeness we'll include it
			name: "topic config has specified processTimeoutDuration",
			fields: fields{
				topicConfig: ConsumerTopicConfig{
					ProcessTimeoutMillis: new(1000),
				},
			},
			want: time.Second,
		},
		{
			// this case shouldn't happen as zkafka should set a default when this field is nil. But for completeness we'll include it
			name: "topic config has missing processTimeoutDuration",
			fields: fields{
				topicConfig: ConsumerTopicConfig{},
			},
			want: time.Second * 60,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer recoverThenFail(t)
			w := &Work{
				topicConfig: tt.fields.topicConfig,
			}
			if got := w.processTimeoutDuration(); got != tt.want {
				t.Errorf("processTimeoutDuration() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestWork_WithOptions(t *testing.T) {
	defer recoverThenFail(t)

	tp := noop.TracerProvider{}
	propagator := propagation.TraceContext{}

	wf := NewWorkFactory(FakeClient{}, WithTracerProvider(tp), WithTextMapPropagator(propagator))

	work, err := wf.Create(ConsumerTopicConfig{}, &timeDelayProcessor{})
	require.NoError(t, err)

	require.Equal(t, tp.Tracer(""), work.tracer)
}

func TestWork_WithTextMapPropagator_CanOverrideFactoryPropagator(t *testing.T) {
	defer recoverThenFail(t)

	propagator := propagation.TraceContext{}

	wf := NewWorkFactory(FakeClient{}, WithTextMapPropagator(propagator))

	w1, err := wf.Create(ConsumerTopicConfig{}, &timeDelayProcessor{})
	require.NoError(t, err)
	require.NotNil(t, w1.p)

	w2, err := wf.Create(ConsumerTopicConfig{}, &timeDelayProcessor{}, func(s *WorkSettings) {
		s.TextMapPropagator = nil
	})
	require.NoError(t, err)
	require.Nil(t, w2.p)
}

// TestWork_ShouldCommitMessagesProperly asserts the behavior of committing kafka messages.
// Messages should be committed as they complete as long as there aren't lower offset messages still in progress.
// This tests specifies processing delay times such that low offsets finish after high offsets and asserts that the storeOffsets method
// isn't called until these lower offsets complete
// In this test case we read the following {partition, offsets}:
// {1,1}, {2,1}, {1,2}, {1,3}
// and we finish processing them in the following order at time t
// {2,1} t=0, {1,3} t=0, {1,2} t=90, {1,1} t=100 (it should be noted {2,1} and {1,3} have the same specified finish time)
// and could be swapped by chance. Also, the times are using a system clock, so are subject to some wiggle. Hopefully the delays
// are large enough that we don't run into weird behaviors and the assertions can remain unchanged.
// {2,1} comes and is the only message inwork for that partition. A commit is executed
// {1,3} comes in, but {1,2} and {1,1} are still inwork. No commit done as lower offsets are inwork
// {1,2} comes in. Same story as above
// {1,1} comes in, and partition 1 can be committed. We'll only do 1 commit for the largest one {1,3}
// We'll assert that we only see two commits {2,1} and {1,3}
func TestWork_ShouldCommitMessagesProperly(t *testing.T) {
	defer recoverThenFail(t)

	type testInput struct {
		// the message to be processed
		//
		msg kafka.Message
		// a simulated process delay for the associated message
		processDelay time.Duration
	}

	topicName := "topic"
	now := time.Now()
	inputs := []testInput{
		{
			msg: kafka.Message{
				TopicPartition: kafka.TopicPartition{Partition: 1, Offset: 1, Topic: &topicName},
				Timestamp:      now,
			},
			processDelay: time.Millisecond * 100,
		},
		{
			msg: kafka.Message{
				TopicPartition: kafka.TopicPartition{Partition: 2, Offset: 1, Topic: &topicName},
				Timestamp:      now,
			},
			processDelay: time.Millisecond * 0,
		},
		{
			msg: kafka.Message{
				TopicPartition: kafka.TopicPartition{Partition: 1, Offset: 2, Topic: &topicName},
				Timestamp:      now,
			},
			processDelay: time.Millisecond * 50,
		},
		{
			msg: kafka.Message{
				TopicPartition: kafka.TopicPartition{Partition: 1, Offset: 3, Topic: &topicName},
				Timestamp:      now,
			},
			processDelay: time.Millisecond * 0,
		},
	}

	consumer := &scriptedConsumer{}
	msgToDelay := make(map[key]time.Duration)
	for i := range inputs {
		consumer.msgs = append(consumer.msgs, &inputs[i].msg)
		msgToDelay[key{partition: inputs[i].msg.TopicPartition.Partition, offset: int64(inputs[i].msg.TopicPartition.Offset)}] = inputs[i].processDelay
	}

	processor := timeDelayProcessor{
		msgToDelay: msgToDelay,
	}

	l := NoopLogger{}

	r := KReader{
		tCommitMgr: newTopicCommitMgr(),
		consumer:   consumer,
		topicConfig: ConsumerTopicConfig{
			ReadTimeoutMillis: new(1),
		},
		logger: l,
	}

	wf := WorkFactory{
		logger: l,
		tp:     noop.TracerProvider{},
		p:      propagation.TraceContext{},
	}

	countMtx := sync.Mutex{}
	processCount := 0
	var msgTimeStamp time.Time
	// we need to be in a concurrent environment so that we can simulate work happening simultaneously and finishing in orders
	// different from how the messages are read from the topic.
	// Additionally, we'll specify a callback function which will update as messages are processed
	work, err := wf.Create(ConsumerTopicConfig{}, &processor, WithSpeedup(5), WithOnDone(func(ctx context.Context, m *Message, _ error) {
		countMtx.Lock()
		processCount += 1
		msgTimeStamp = m.TimeStamp
		countMtx.Unlock()
	}))
	require.NoError(t, err)
	work.reader = &r

	// act
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		work.Run(ctx, nil)
	}()

	require.Eventually(t, func() bool {
		countMtx.Lock()
		defer countMtx.Unlock()
		return processCount == len(inputs)
	}, 10*time.Second, time.Millisecond)
	cancel()

	countMtx.Lock()
	defer countMtx.Unlock()
	require.Equal(t, now, msgTimeStamp, "expected timestamp in kafka.Message to be mapped zkafka.Message")
	storedOffsets := consumer.storedByPartition()

	// These are the largest offsets that are processed. They should show up last (because larger offsets shouldn't be stored
	// before smaller offsets) in stored offsets which is ordered
	// by the call order to store offsets
	expectedPartition1Offset := kafka.TopicPartition{Topic: &topicName, Partition: 1, Offset: 4}
	expectedPartition2Offset := kafka.TopicPartition{Topic: &topicName, Partition: 2, Offset: 2}
	//
	assertContains(t, expectedPartition1Offset, storedOffsets[1])
	assertContains(t, expectedPartition2Offset, storedOffsets[2])
	// last storedOffset should be equal to our expectation
	assertEqual(t, expectedPartition1Offset, storedOffsets[1][len(storedOffsets[1])-1])
	assertEqual(t, expectedPartition2Offset, storedOffsets[2][len(storedOffsets[2])-1])

	partitions := []int32{1, 2}
	for _, partition := range partitions {
		c := r.tCommitMgr.get(topicName)
		require.Contains(t, c.partitionToInWork, partition, "expect inwork message map to contain holder for visited partition")
		require.Empty(t, c.partitionToInWork[partition].data, "all messages should be purged from heap")
		require.Contains(t, c.partitionToCompleted, partition, "expect partitionToCompleted message map to contain holder for visited partition")
		require.Empty(t, c.partitionToCompleted[partition].data, "all messages should be purged from heap")
	}
}

// TestWork_CommitManagerBeEmptyAfterAllProcessingCompletes asserts that the heaps tracked by the commitManager
// is empty after the conclusion of processing. This should be true as the commitManager is only responsible for
// tracking commits that have yet to be committed (typically because they finish out of order)
func TestWork_CommitManagerIsEmptyAfterAllProcessingCompletes(t *testing.T) {
	t.Parallel()
	messageCount := 10000
	partitionCount := 3
	mc := newMockCluster(t)
	topicName := newMockTopic(t, mc, partitionCount)
	client := newMockClusterClient(t, mc)
	writeKeyedMessages(t, client, topicName, messageCount)

	// random processing delays so messages finish in a different order from how they're read
	processor := fakeProcessor{process: func(context.Context, *Message) error {
		time.Sleep(time.Duration(rand.Intn(10)) * time.Millisecond)
		return nil
	}}
	processCount := atomic.Int64{}
	topicConfig := mockReaderConfig(topicName)
	work, err := NewWorkFactory(client).Create(topicConfig, &processor, WithSpeedup(100), WithOnDone(func(_ context.Context, _ *Message, _ error) {
		processCount.Add(1)
	}))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	// Run must return before the client (and its consumer) is closed
	done := make(chan struct{})
	defer func() { cancel(); <-done }()
	go func() {
		defer close(done)
		work.Run(ctx, nil)
	}()

	// wait until all our input messages have been processed
	require.Eventually(t, func() bool { return processCount.Load() == int64(messageCount) }, 30*time.Second, time.Millisecond,
		"test did not complete in expected time")
	r, err := client.Reader(ctx, topicConfig)
	require.NoError(t, err)
	c := r.(*KReader).tCommitMgr.get(topicName)

	for partition := range partitionCount {
		require.Contains(t, c.partitionToInWork, int32(partition), "expect inwork message map to contain holder for visited partition")
		require.Empty(t, c.partitionToInWork[int32(partition)].data, "expect inwork message map to contain holder for visited partition")
		require.Contains(t, c.partitionToCompleted, int32(partition), "expect partitionToCompleted message map to contain holder for visited partition")
		require.Empty(t, c.partitionToInWork[int32(partition)].data, "expect inwork message map to contain holder for visited partition")
	}
}

// TestWork_WithDoneWithContext asserts that the context in the done
// callback matches the context of the processed message.
func TestWork_WithDoneWithContext(t *testing.T) {
	t.Parallel()
	messageCount := 100
	mc := newMockCluster(t)
	topicName := newMockTopic(t, mc, 3)
	client := newMockClusterClient(t, mc)
	writeKeyedMessages(t, client, topicName, messageCount)

	processor := fakeProcessor{process: func(context.Context, *Message) error {
		time.Sleep(time.Duration(rand.Intn(10)) * time.Millisecond)
		return nil
	}}
	countMtx := sync.Mutex{}
	processCount := atomic.Int64{}

	// Keep an array of the message keys seen (message keys were chosen to be string representation of ints)
	// Check that all have been seen after all messages are processed.
	msgsSeen := map[string]bool{}

	work, err := NewWorkFactory(client).Create(mockReaderConfig(topicName), &processor, WithSpeedup(100), WithOnDone(func(ctx context.Context, msg *Message, _ error) {
		countMtx.Lock()
		processCount.Add(1)
		msgsSeen[derefKey(msg.Key)] = true // Mark this context as seen
		countMtx.Unlock()
	}))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	// Run must return before the client (and its consumer) is closed
	done := make(chan struct{})
	defer func() { cancel(); <-done }()
	go func() {
		defer close(done)
		work.Run(ctx, nil)
	}()

	// wait until all our input messages have been processed
	require.Eventually(t, func() bool { return processCount.Load() == int64(messageCount) }, 30*time.Second, 100*time.Microsecond)

	// Make sure all messages were processed
	countMtx.Lock()
	defer countMtx.Unlock()
	for i := range messageCount {
		require.Contains(t, msgsSeen, strconv.Itoa(i), "msg.Key not marked as seen (indicating it was not processed)")
	}
}

// writeKeyedMessages writes count messages keyed "0".."count-1" to topic, concurrently so large counts stay quick.
func writeKeyedMessages(t *testing.T, client *Client, topic string, count int) {
	t.Helper()
	w, err := client.Writer(t.Context(), ProducerTopicConfig{ClientID: "writer", Topic: topic})
	require.NoError(t, err)
	var g errgroup.Group
	g.SetLimit(100)
	for i := range count {
		g.Go(func() error {
			_, err := w.WriteKey(t.Context(), strconv.Itoa(i), i)
			return err
		})
	}
	require.NoError(t, g.Wait())
}

func Test_busyLoopBreaker_waitRespectsMaxPause(t *testing.T) {
	defer recoverThenFail(t)
	blb := busyLoopBreaker{
		mtx:      sync.Mutex{},
		maxPause: time.Microsecond,
	}
	// if this doesn't respect maxPause it would pause here indefinitely
	blocker, _ := blb.wait()
	<-blocker
}

// Test_busyLoopBreaker_waitRespectsRelease asserts that calling release() ends a wait occurring at the wait() site.
// It runs in a synctest bubble, so the fake clock can't reach maxPause while the test goroutine is running: only
// release() can unblock the waiter.
func Test_busyLoopBreaker_waitRespectsRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// arrange
		blb := busyLoopBreaker{maxPause: 100 * time.Second}
		finished := make(chan struct{})
		go func() {
			blocker, _ := blb.wait()
			<-blocker
			close(finished)
		}()
		synctest.Wait() // the goroutine is now blocked at the wait() site

		// act
		blb.release()
		synctest.Wait()

		// assert
		select {
		case <-finished:
		default:
			t.Fatal("blb.release() did not return from the blb.wait() site")
		}
	})
}

func Test_ShouldNotCircuitBreak(t *testing.T) {
	type testCase struct {
		err                   error
		shouldNotCircuitBreak bool
		description           string
	}

	tests := []testCase{
		{
			err:                   nil,
			shouldNotCircuitBreak: true,
			description:           "nil error should not trigger circuit breaker",
		},
		{
			err:                   errors.New("foobar"),
			shouldNotCircuitBreak: false,
			description:           "generic error should trigger circuit breaker",
		},
		{
			err: ProcessError{
				Err:                 errors.New("foobar"),
				DisableCircuitBreak: true,
			},
			shouldNotCircuitBreak: true,
			description:           "processerror with circuit break flag set should not trigger circuit breaker",
		},
		{
			err: ProcessError{
				Err:                 errors.New("foobar"),
				DisableCircuitBreak: false,
			},
			shouldNotCircuitBreak: false,
			description:           "processerror with circuit break flag NOT set should trigger circuit breaker",
		},
		{
			err: processorError{
				inner: errors.New("foobar"),
			},
			shouldNotCircuitBreak: false,
			description:           "workererror defaults to circuit break",
		},
		{
			err: processorError{
				inner: ProcessError{
					Err:                 errors.New("foobar"),
					DisableCircuitBreak: true,
				},
			},
			shouldNotCircuitBreak: true,
			description:           "workererror is properly unwrapped to check for processerror flag",
		},
		{
			err: processorError{
				inner: ProcessError{
					Err:                 errors.New("foobar"),
					DisableCircuitBreak: false,
				},
			},
			shouldNotCircuitBreak: false,
			description:           "workererror is properly unwrapped to check for processerror flag",
		},
	}

	for _, test := range tests {
		t.Run(test.description, func(t *testing.T) {
			defer recoverThenFail(t)
			require.Equalf(t, test.shouldNotCircuitBreak, shouldNotCircuitBreak(test.err), test.description)
		})
	}
}

// Test_selectPartitionIndex_SelectsDifferentForDifferentInputsSometimes tests that the selectPartitionIndex function
// will return different values for different inputs sometimes. This is a probabilistic test, so it's possible that
// there are no collisions in 10 runs, but the probability of that is (1/10)^10, so it's unlikely.
// This test is meant to catch any obvious issues with the implementation (always returning the same index).
func Test_selectPartitionIndex_SelectsDifferentForDifferentInputsSometimes(t *testing.T) {
	for range 10 {
		str1 := uuid.NewString()
		str2 := uuid.NewString()
		index1, err := selectPartitionIndex(&str1, 10)
		require.NoError(t, err)

		index2, err := selectPartitionIndex(&str2, 10)
		require.NoError(t, err)
		// break early, because we got generated different indexes for different inputs
		if index1 != index2 {
			return
		}
	}
	t.Fatal(t, "10 executions of SelectIndex were run which, for a proper implementation of SelectIndex has a (1/10)^10 chance of generating collisions each time."+
		" Likely there's an issue with the implementation")
}

func Test_selectPartitionIndex_SelectsDifferentForEmptyStringWithNilKeySometimes(t *testing.T) {
	for range 10 {
		index1, err := selectPartitionIndex(nil, 10)
		require.NoError(t, err)

		index2, err := selectPartitionIndex(nil, 10)
		require.NoError(t, err)
		// break early, because we got generated different indexes for different inputs
		if index1 != index2 {
			return
		}
	}
	t.Fatal("10 executions of SelectIndex with empty key marked as nil were run which, for a proper implementation of SelectIndex has a (1/10)^10 chance of generating collisions each time." +
		" Likely there's an issue with the implementation")
}

func Test_selectPartitionIndex_SelectsSamePartitionWithEmptyKey(t *testing.T) {
	for range 10 {
		index1, err := selectPartitionIndex(new(""), 10)
		require.NoError(t, err)

		index2, err := selectPartitionIndex(new(""), 10)
		require.NoError(t, err)

		require.Equal(t, index1, index2, "Expected that an empty string key always selects the same partition")
	}
}

func Test_calcDelay(t *testing.T) {
	now := time.Now()
	dc := delayCalculator{getNow: func() time.Time { return now }}

	type testCase struct {
		name            string
		configuredDelay time.Duration
		msgTimestamp    time.Time
		expectedDelay   time.Duration
	}

	testCases := []testCase{
		{
			name:            "timely-message-pays-full-delay-penalty",
			configuredDelay: time.Hour,
			msgTimestamp:    now,
			expectedDelay:   time.Hour,
		},
		{
			name:            "message-delayed-by-1-second-pays-delay-penalty-less-that-already-incurred-penalty",
			configuredDelay: 5 * time.Second,
			msgTimestamp:    now.Add(-1 * time.Second),
			expectedDelay:   4 * time.Second,
		},
		{
			name:            "message-delayed-by-2-second-pays-delay-penalty-less-that-already-incurred-penalty",
			configuredDelay: 5 * time.Second,
			msgTimestamp:    now.Add(-2 * time.Second),
			expectedDelay:   3 * time.Second,
		},
		{
			name:            "message-delayed-by-4-second-pays-delay-penalty-less-that-already-incurred-penalty",
			configuredDelay: 5 * time.Second,
			msgTimestamp:    now.Add(-4 * time.Second),
			expectedDelay:   1 * time.Second,
		},
		{
			name:            "message-delayed-by-configureDela-second-pays-no-delay-penalty",
			configuredDelay: 5 * time.Second,
			msgTimestamp:    now.Add(-5 * time.Second),
			expectedDelay:   0 * time.Second,
		},
		{
			name:            "future-messages-dont-incur-additional-delay",
			configuredDelay: 5 * time.Second,
			msgTimestamp:    now.Add(1 * time.Second),
			expectedDelay:   5 * time.Second,
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			delay := dc.remaining(tc.configuredDelay, tc.msgTimestamp)
			require.Equal(t, delay, tc.expectedDelay)
		})
	}
}

func Fuzz_selectPartitionIndexAlwaysReturnsErrorWhenPartitionCountIsNotPositive(f *testing.F) {
	f.Add("hello", -3)
	f.Fuzz(func(t *testing.T, s string, max int) {
		if max > 0 {
			t.Skip()
		}
		_, err := selectPartitionIndex(&s, max)
		require.Error(t, err)
	})
}

func Fuzz_selectPartitionIndexNeverReturnsErrorWhenPartitionCountIsPositive(f *testing.F) {
	f.Add("hello", 9)
	f.Fuzz(func(t *testing.T, s string, max int) {
		if max < 1 {
			t.Skip()
		}
		index, err := selectPartitionIndex(&s, max)
		require.NoError(t, err)
		require.Less(t, index, max)
	})
}

func Fuzz_selectPartitionIndexReturnsSameIndexForSameString(f *testing.F) {
	f.Add("hello")
	f.Fuzz(func(t *testing.T, s string) {
		index1, err := selectPartitionIndex(&s, 10)
		require.NoError(t, err)
		index2, err := selectPartitionIndex(&s, 10)
		require.NoError(t, err)
		require.Equal(t, index1, index2, "Selected index should be the same for the same string")
	})
}

// Fuzz_AnySpeedupInputAlwaysCreatesABufferedChannel tests that the speedup parameter always creates a buffered channel
// for messageBuffer and virtualParititions
// messageBuffer is used to limit the number of outstanding messages that can be read from kafka which haven't been processed
func Fuzz_AnySpeedupInputAlwaysCreatesABufferedChannel(f *testing.F) {
	f.Add(uint16(9))

	f.Fuzz(func(t *testing.T, speedup uint16) {
		wf := NewWorkFactory(FakeClient{})
		p := timeDelayProcessor{}
		w, err := wf.Create(ConsumerTopicConfig{}, &p, WithSpeedup(uint(speedup)))
		require.NoError(t, err)
		require.Greater(t, cap(w.messageBuffer), 0)
	})
}

type stdLogger struct{}

func (l stdLogger) Debugw(_ context.Context, msg string, keysAndValues ...any) {
	// log.Printf("Debugw-"+msg, keysAndValues...)
}

func (l stdLogger) Infow(_ context.Context, msg string, keysAndValues ...any) {
	log.Printf("Infow-"+msg, keysAndValues...)
}

func (l stdLogger) Errorw(_ context.Context, msg string, keysAndValues ...any) {
	log.Printf("Errorw-"+msg, keysAndValues...)
}

func (l stdLogger) Warnw(_ context.Context, msg string, keysAndValues ...any) {
	log.Printf("Warnw-"+msg, keysAndValues...)
}

type key struct {
	partition int32
	offset    int64
}

// timeDelayProcessor allows the simulation of processing delay on a per-message basis.
type timeDelayProcessor struct {
	// msgToDelay stores how long a particular messages simulated delay should be. It uses the offset and partition to identify the processDelay
	msgToDelay map[key]time.Duration
}

func (m *timeDelayProcessor) Process(_ context.Context, message *Message) error {
	timeDelay := m.msgToDelay[key{partition: message.Partition, offset: message.Offset}]
	time.Sleep(timeDelay)
	return nil
}

func assertContains(t *testing.T, wantIn kafka.TopicPartition, options []kafka.TopicPartition) {
	t.Helper()
	if slices.Contains(options, wantIn) {
		return
	}
	msg := fmt.Sprintf("expected wantIn to appear in provided options\nwantIn: %s\noptions: %+v\n", wantIn, options)
	t.Fatal(msg)
}

type workSettings struct {
	shutdownSig chan struct{}
}

func (w *workSettings) ShutdownSig() <-chan struct{} {
	return w.shutdownSig
}

type fakeProcessor struct {
	process func(context.Context, *Message) error
}

func (p *fakeProcessor) Process(ctx context.Context, msg *Message) error {
	if p.process != nil {
		return p.process(ctx, msg)
	}
	return nil
}

func TestWork_DeadLetterSettings_SeededBeforeCallerOptions(t *testing.T) {
	t.Run("caller option observes and can modify topicConfig DeadLetterTopicConfig", func(t *testing.T) {
		mockReader := &KReader{
			tCommitMgr:  newTopicCommitMgr(),
			topicConfig: ConsumerTopicConfig{ReadTimeoutMillis: new(1)},
			logger:      NoopLogger{},
		}
		var capturedWriterCfg ProducerTopicConfig
		fakeClient := &recordingClient{
			r: mockReader,
			onWriter: func(cfg ProducerTopicConfig) {
				capturedWriterCfg = cfg
			},
		}

		var seenBeforeOverride *DeadLetterSettings
		wf := NewWorkFactory(fakeClient)
		work, err := wf.Create(
			ConsumerTopicConfig{
				ClientID: "c",
				GroupID:  "g",
				Topic:    "main-topic",
				DeadLetterTopicConfig: &ProducerTopicConfig{
					ClientID: "dlt-client",
					Topic:    "orig-dlt",
				},
			},
			&fakeProcessor{},
			func(s *WorkSettings) {
				if s.DeadLetter != nil {
					cp := *s.DeadLetter
					seenBeforeOverride = &cp
					s.DeadLetter.Topic.Topic = "overridden-dlt"
				}
			},
		)
		require.NoError(t, err)

		require.NotNil(t, seenBeforeOverride)
		require.Equal(t, "orig-dlt", seenBeforeOverride.Topic.Topic)
		require.NotEmpty(t, work.onDones)

		// Trigger the DLT onDone hook with an error so it lazily fetches the DLT writer.
		work.onDones[len(work.onDones)-1](t.Context(), &Message{Value: []byte("bad")}, errors.New("boom"))
		require.Equal(t, "overridden-dlt", capturedWriterCfg.Topic)
	})

	t.Run("caller option can clear seeded DeadLetter", func(t *testing.T) {
		wf := NewWorkFactory(FakeClient{})
		work, err := wf.Create(
			ConsumerTopicConfig{
				ClientID: "c",
				GroupID:  "g",
				Topic:    "main-topic",
				DeadLetterTopicConfig: &ProducerTopicConfig{
					ClientID: "dlt-client",
					Topic:    "orig-dlt",
				},
			},
			&fakeProcessor{},
			func(s *WorkSettings) {
				s.DeadLetter = nil
			},
		)
		require.NoError(t, err)
		require.Empty(t, work.onDones)
	})

	t.Run("invalid DeadLetter topic returns error from Create", func(t *testing.T) {
		wf := NewWorkFactory(FakeClient{})

		w, err := wf.Create(
			ConsumerTopicConfig{
				ClientID: "c",
				GroupID:  "g",
				Topic:    "main-topic",
				DeadLetterTopicConfig: &ProducerTopicConfig{
					Topic: "",
				},
			},
			&fakeProcessor{},
		)
		require.Nil(t, w)
		require.ErrorContains(t, err, "missing topic name")

		w, err = wf.Create(
			ConsumerTopicConfig{
				GroupID: "g",
				Topic:   "main-topic",
			},
			&fakeProcessor{},
			func(s *WorkSettings) {
				s.DeadLetter = &DeadLetterSettings{
					Topic: ProducerTopicConfig{Topic: "dlt-without-client-id"},
				}
			},
		)
		require.Nil(t, w)
		require.ErrorContains(t, err, "ClientID must not be empty")
	})
}

func TestWork_WithDisableCircuitBreaker_BoolToggle(t *testing.T) {
	wf := NewWorkFactory(FakeClient{})

	wDisabled, err := wf.Create(ConsumerTopicConfig{}, &fakeProcessor{}, WithDisableCircuitBreaker(true))
	require.NoError(t, err)
	require.True(t, wDisabled.disableCb)

	wReenabled, err := wf.Create(ConsumerTopicConfig{}, &fakeProcessor{}, WithDisableCircuitBreaker(true), WithDisableCircuitBreaker(false))
	require.NoError(t, err)
	require.False(t, wReenabled.disableCb)
}

type recordingClient struct {
	r        Reader
	onWriter func(ProducerTopicConfig)
}

func (c *recordingClient) Reader(_ context.Context, _ ConsumerTopicConfig, _ ...ReaderOption) (Reader, error) {
	return c.r, nil
}

func (c *recordingClient) Writer(_ context.Context, cfg ProducerTopicConfig, _ ...WriterOption) (Writer, error) {
	if c.onWriter != nil {
		c.onWriter(cfg)
	}
	return nil, errors.New("not needed")
}

func (c *recordingClient) Close() error { return nil }

// scriptedConsumer is a kafkaConsumer which returns msgs in order then times out, recording every StoreOffsets call.
// It lets a test pin the read order and observe each stored offset, neither of which a mock cluster exposes.
type scriptedConsumer struct {
	kafkaConsumer
	mu     sync.Mutex
	msgs   []*kafka.Message
	stored []kafka.TopicPartition
}

func (c *scriptedConsumer) SubscribeTopics([]string, kafka.RebalanceCb) error { return nil }

func (c *scriptedConsumer) ReadMessage(time.Duration) (*kafka.Message, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.msgs) == 0 {
		return nil, kafka.NewError(kafka.ErrTimedOut, "timed out", false)
	}
	msg := c.msgs[0]
	c.msgs = c.msgs[1:]
	return msg, nil
}

func (c *scriptedConsumer) StoreOffsets(offsets []kafka.TopicPartition) ([]kafka.TopicPartition, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stored = append(c.stored, offsets...)
	return offsets, nil
}

func (c *scriptedConsumer) Close() error { return nil }

// storedByPartition returns the stored offsets grouped by partition, in the order they were stored.
func (c *scriptedConsumer) storedByPartition() map[int][]kafka.TopicPartition {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[int][]kafka.TopicPartition{}
	for _, tp := range c.stored {
		out[int(tp.Partition)] = append(out[int(tp.Partition)], tp)
	}
	return out
}
