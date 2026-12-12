package fakezkafka_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/zillow/zkafka/v3"
	"github.com/zillow/zkafka/v3/fakezkafka"
	"go.opentelemetry.io/otel/trace"
)

type DummyMessage struct {
	A string
}

func earliest(topic string) zkafka.ConsumerTopicConfig {
	return zkafka.ConsumerTopicConfig{
		ClientID:        "x",
		GroupID:         uuid.NewString(),
		Topic:           topic,
		AdditionalProps: map[string]any{"auto.offset.reset": "earliest"},
	}
}

func TestReader_FirstTimeForGroupId(t *testing.T) {
	cp := fakezkafka.NewClientProvider()
	tc := zkafka.ConsumerTopicConfig{
		ClientID: "x",
		GroupID:  "123",
		Topic:    "topic1",
	}
	reader1, err := cp.Reader(t.Context(), tc)
	require.NoError(t, err)

	reader2, err := cp.Reader(t.Context(), tc)
	require.NoError(t, err)

	require.Same(t, reader1, reader2, "expected readers to be same for equivalent topic config")
}

func Test_WriterMethodReturnsSameInstance(t *testing.T) {
	cp := fakezkafka.NewClientProvider()
	tc := zkafka.ProducerTopicConfig{
		ClientID: "x",
		Topic:    "topic1",
	}
	writer1, err := cp.Writer(t.Context(), tc)
	require.NoError(t, err)

	writer2, err := cp.Writer(t.Context(), tc)
	require.NoError(t, err)

	require.Same(t, writer1, writer2, "expected writer to be same for equivalent topic config")
}

func Test_CanRetrieveMessageUsingClientProviderWhenInBounds(t *testing.T) {
	ctx := t.Context()
	cp := fakezkafka.NewClientProvider()

	writer, err := cp.Writer(ctx, zkafka.ProducerTopicConfig{ClientID: "x", Topic: "topic1"})
	require.NoError(t, err)

	msg := DummyMessage{A: "xxx"}
	_, err = writer.Write(ctx, msg)
	require.NoError(t, err)

	_, err = writer.Write(ctx, msg)
	require.NoError(t, err)

	for offset := range 2 {
		kmsg, err := cp.MsgAtOffset(ctx, "topic1", offset)
		require.NoError(t, err)

		got := DummyMessage{}
		require.NoError(t, kmsg.Decode(&got))
		require.Equal(t, msg, got)
	}

	_, err = cp.MsgAtOffset(ctx, "topic1", 2)
	require.Error(t, err)
}

func Test_RestartsCorrectlyAtLastCommit(t *testing.T) {
	ctx := t.Context()
	cp := fakezkafka.NewClientProvider()

	writer, err := cp.Writer(ctx, zkafka.ProducerTopicConfig{ClientID: "x", Topic: "topic1"})
	require.NoError(t, err)

	msg1In := DummyMessage{A: "xxx"}
	_, err = writer.Write(ctx, msg1In)
	require.NoError(t, err)

	msg2In := DummyMessage{A: "yyy"}
	_, err = writer.Write(ctx, msg2In)
	require.NoError(t, err)

	cc := earliest("topic1")
	reader, err := cp.Reader(ctx, cc)
	require.NoError(t, err)

	kmsg1, err := reader.Read(ctx)
	require.NoError(t, err)
	require.NotNil(t, kmsg1)

	gotMsg1 := DummyMessage{}
	require.NoError(t, kmsg1.Decode(&gotMsg1))
	require.Equal(t, msg1In, gotMsg1)
	kmsg1.Done()

	require.NoError(t, reader.Close())

	reader2, err := cp.Reader(ctx, cc)
	require.NoError(t, err)

	kmsg2, err := reader2.Read(ctx)
	require.NoError(t, err)
	require.NotNil(t, kmsg2)

	gotMsg2 := DummyMessage{}
	require.NoError(t, kmsg2.Decode(&gotMsg2))
	require.Equal(t, msg2In, gotMsg2)
}

func Test_WriteRaw(t *testing.T) {
	ctx := t.Context()
	cp := fakezkafka.NewClientProvider()

	topic := "topic1"
	writer, err := cp.Writer(ctx, zkafka.ProducerTopicConfig{ClientID: "x", Topic: topic})
	require.NoError(t, err)

	input := DummyMessage{A: "xxx"}
	value, err := json.Marshal(input)
	require.NoError(t, err)

	_, err = writer.WriteRaw(ctx, new(""), value)
	require.NoError(t, err)

	_, err = writer.WriteRaw(ctx, new(""), value)
	require.NoError(t, err)

	for offset := range 2 {
		kmsg, err := cp.MsgAtOffset(ctx, topic, offset)
		require.NoError(t, err)

		got := DummyMessage{}
		require.NoError(t, kmsg.Decode(&got))
		require.Equal(t, input, got)
	}

	_, err = cp.MsgAtOffset(ctx, topic, 2)
	require.Error(t, err)

	reader, err := cp.Reader(ctx, earliest(topic))
	require.NoError(t, err)

	msg, err := reader.Read(ctx)
	require.NoError(t, err)

	got := DummyMessage{}
	require.NoError(t, msg.Decode(&got))
	require.Equal(t, input, got)
}

func Test_ConsumerStartsAtRightSpotPerConfig(t *testing.T) {
	ctx := t.Context()
	cp := fakezkafka.NewClientProvider()

	topic := "topic1"
	writer, err := cp.Writer(ctx, zkafka.ProducerTopicConfig{ClientID: "x", Topic: topic})
	require.NoError(t, err)

	msg := DummyMessage{A: "xxx"}
	_, err = writer.Write(ctx, msg)
	require.NoError(t, err)

	_, err = writer.Write(ctx, msg)
	require.NoError(t, err)

	ctc := earliest(topic)
	reader1, err := cp.Reader(ctx, ctc)
	require.NoError(t, err)

	kmsg, err := reader1.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(0), kmsg.Offset)

	ctc2 := ctc
	ctc2.GroupID += "ccc"
	ctc2.ClientID += "ccc"
	ctc2.AdditionalProps = nil
	reader2, err := cp.Reader(ctx, ctc2)
	require.NoError(t, err)

	kmsg2, err := reader2.Read(ctx)
	require.NoError(t, err)
	require.Nil(t, kmsg2)

	_, err = writer.Write(ctx, msg)
	require.NoError(t, err)

	kmsg3, err := reader2.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(2), kmsg3.Offset)
}

func Test_DifferentConsumerGroupsCanReadSameMessages(t *testing.T) {
	ctx := t.Context()
	cp := fakezkafka.NewClientProvider()

	writer, err := cp.Writer(ctx, zkafka.ProducerTopicConfig{ClientID: "123", Topic: "topicX"})
	require.NoError(t, err)

	resp, err := writer.Write(ctx, DummyMessage{A: "1"})
	require.NoError(t, err)
	require.Equal(t, zkafka.Response{Partition: 0, Offset: 0}, resp)

	reader1, err := cp.Reader(ctx, earliest("topicX"))
	require.NoError(t, err)
	reader2, err := cp.Reader(ctx, earliest("topicX"))
	require.NoError(t, err)

	msg1, err := reader1.Read(ctx)
	require.NoError(t, err)
	msg2, err := reader2.Read(ctx)
	require.NoError(t, err)

	require.Equal(t, msg1.Topic, msg2.Topic)
	require.Equal(t, msg1.Partition, msg2.Partition)
	require.Equal(t, msg1.Offset, msg2.Offset)
}

func Test_Assignments(t *testing.T) {
	ctx := t.Context()
	cp := fakezkafka.NewClientProvider()

	topic := "topic"
	reader, err := cp.Reader(ctx, zkafka.ConsumerTopicConfig{ClientID: "x", GroupID: "bbb", Topic: topic})
	require.NoError(t, err)

	assignments, err := reader.Assignments(ctx)
	require.NoError(t, err)

	require.Equal(t, []zkafka.Assignment{{Partition: 0, Topic: topic}}, assignments)
}

func Test_WriteHeadersArePropagated(t *testing.T) {
	ctx := t.Context()
	cp := fakezkafka.NewClientProvider()

	topic := "topic1"
	writer, err := cp.Writer(ctx, zkafka.ProducerTopicConfig{ClientID: "x", Topic: topic})
	require.NoError(t, err)

	headers := map[string]string{"a": "1", "b": "2"}
	_, err = writer.Write(ctx, DummyMessage{A: "x"}, zkafka.WithHeaders(headers))
	require.NoError(t, err)
	_, err = writer.WriteKey(ctx, "k", DummyMessage{A: "x"}, zkafka.WithHeaders(headers))
	require.NoError(t, err)
	_, err = writer.WriteRaw(ctx, nil, []byte(`{}`), zkafka.WithHeaders(headers))
	require.NoError(t, err)

	want := map[string][]byte{"a": []byte("1"), "b": []byte("2")}
	msgs := cp.TopicMessages(ctx, topic)
	require.Len(t, msgs, 3)
	for i, m := range msgs {
		require.Equal(t, want, m.Headers, "message %d", i)
	}

	reader, err := cp.Reader(ctx, earliest(topic))
	require.NoError(t, err)
	read, err := reader.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, want, read.Headers)
}

func Test_TracePropagationReplacesWriteHeaderWithSameKey(t *testing.T) {
	cp := fakezkafka.NewClientProvider()

	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1},
		SpanID:     trace.SpanID{2},
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(t.Context(), sc)

	writer, err := cp.Writer(ctx, zkafka.ProducerTopicConfig{ClientID: "x", Topic: "topic1"})
	require.NoError(t, err)

	_, err = writer.Write(ctx, DummyMessage{A: "x"}, zkafka.WithHeaders(map[string]string{
		"traceparent": "user-value",
		"a":           "1",
	}))
	require.NoError(t, err)

	msg, err := cp.MsgAtOffset(ctx, "topic1", 0)
	require.NoError(t, err)
	require.Equal(t, map[string][]byte{
		"traceparent": []byte("00-01000000000000000000000000000000-0200000000000000-01"),
		"a":           []byte("1"),
	}, msg.Headers)
}

func TestWriter_SettingWriteErrorResultsInErrorAfterWrite(t *testing.T) {
	ctx := t.Context()
	cp := fakezkafka.NewClientProvider()
	tc := zkafka.ProducerTopicConfig{ClientID: "x", Topic: "topic1"}

	writer, err := cp.Writer(ctx, tc)
	require.NoError(t, err)

	wantErr := errors.New("err")
	cp.SetWriteError(ctx, tc.Topic, func(*string, any, zkafka.ProducerTopicConfig) error {
		return wantErr
	})

	msg := DummyMessage{A: "xxx"}
	_, err = writer.Write(ctx, msg)
	require.ErrorIs(t, err, wantErr)

	_, err = writer.WriteKey(ctx, "", msg)
	require.ErrorIs(t, err, wantErr)

	_, err = writer.WriteRaw(ctx, nil, []byte("Sdf"))
	require.ErrorIs(t, err, wantErr)

	require.Empty(t, cp.TopicMessages(ctx, tc.Topic))
}

func TestWriter_SettingWriteErrorNilResultsInErrorFreeWrite(t *testing.T) {
	ctx := t.Context()
	cp := fakezkafka.NewClientProvider()
	tc := zkafka.ProducerTopicConfig{ClientID: "x", Topic: "topic1"}

	writer, err := cp.Writer(ctx, tc)
	require.NoError(t, err)

	cp.SetWriteError(ctx, tc.Topic, nil)

	_, err = writer.Write(ctx, DummyMessage{A: "xxx"})
	require.NoError(t, err)

	reader, err := cp.Reader(ctx, earliest(tc.Topic))
	require.NoError(t, err)

	kmsg, err := reader.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(0), kmsg.Offset)
}

func TestReader_SettingReadErrorResultsInErrorAfterRead(t *testing.T) {
	ctx := t.Context()
	cp := fakezkafka.NewClientProvider()
	tc := zkafka.ConsumerTopicConfig{ClientID: "x", Topic: "topic1", GroupID: uuid.NewString()}

	reader, err := cp.Reader(ctx, tc)
	require.NoError(t, err)

	wantErr := errors.New("err")
	cp.SetReadError(ctx, tc.Topic, func(string, string, int) error {
		return wantErr
	})

	_, err = reader.Read(ctx)
	require.ErrorIs(t, err, wantErr)

	cp.SetReadError(ctx, tc.Topic, func(string, string, int) error {
		return nil
	})

	_, err = reader.Read(ctx)
	require.NoError(t, err)

	cp.SetReadError(ctx, tc.Topic, nil)

	_, err = reader.Read(ctx)
	require.NoError(t, err)
}

func TestClientProvider_CloseClosesReadersAndIgnoresGroupsWithoutOne(t *testing.T) {
	ctx := t.Context()
	cp := fakezkafka.NewClientProvider()

	_, err := cp.Reader(ctx, earliest("topic1"))
	require.NoError(t, err)
	_, err = cp.Writer(ctx, zkafka.ProducerTopicConfig{ClientID: "x", Topic: "topic2"})
	require.NoError(t, err)
	// creates the group's bookkeeping without a reader
	require.Equal(t, 0, cp.GroupOffset(ctx, "topic2", "no-reader"))

	require.NoError(t, cp.Close())
}

type recordingMarshaler struct {
	unmarshalTopics []string
}

func (r *recordingMarshaler) Marshal(req zkafka.MarshalRequest) ([]byte, error) {
	return json.Marshal(req.Value)
}

func (r *recordingMarshaler) Unmarshal(req zkafka.UnmarshalRequest) error {
	r.unmarshalTopics = append(r.unmarshalTopics, req.Topic)
	return json.Unmarshal(req.Data, req.Target)
}

func Test_StoredMessagesCarryTopicAndOffset(t *testing.T) {
	ctx := t.Context()
	cp := fakezkafka.NewClientProvider()
	m := &recordingMarshaler{}
	topic := "topic1"
	writer, err := cp.Writer(ctx, zkafka.ProducerTopicConfig{ClientID: "x", Topic: topic, Marshaler: m})
	require.NoError(t, err)

	input := DummyMessage{A: "xxx"}
	_, err = writer.Write(ctx, input)
	require.NoError(t, err)
	_, err = writer.Write(ctx, input)
	require.NoError(t, err)

	rc := earliest(topic)
	rc.Marshaler = m
	reader, err := cp.Reader(ctx, rc)
	require.NoError(t, err)
	read, err := reader.Read(ctx)
	require.NoError(t, err)

	atOffset, err := cp.MsgAtOffset(ctx, topic, 1)
	require.NoError(t, err)

	msgs := cp.TopicMessages(ctx, topic)
	require.Len(t, msgs, 2)

	type loc struct {
		Topic     string
		Partition int32
		Offset    int64
	}
	for i, tc := range []struct {
		msg  *zkafka.Message
		want loc
	}{
		{msgs[0], loc{topic, 0, 0}},
		{msgs[1], loc{topic, 0, 1}},
		{atOffset, loc{topic, 0, 1}},
		{read, loc{topic, 0, 0}},
	} {
		require.Equal(t, tc.want, loc{tc.msg.Topic, tc.msg.Partition, tc.msg.Offset}, "message %d", i)

		got := DummyMessage{}
		require.NoError(t, tc.msg.Decode(&got))
		require.Equal(t, input, got)
	}
	require.Equal(t, []string{topic, topic, topic, topic}, m.unmarshalTopics)
}

type jsonFormatter struct{}

func (jsonFormatter) Marshal(v any) ([]byte, error)      { return json.Marshal(v) }
func (jsonFormatter) Unmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }

// stringFormatter writes a string value's bytes as is.
type stringFormatter struct{}

func (stringFormatter) Marshal(v any) ([]byte, error) {
	s, ok := v.(string)
	if !ok {
		return nil, errors.New("stringFormatter: value must be a string")
	}
	return []byte(s), nil
}

func (stringFormatter) Unmarshal(data []byte, v any) error {
	p, ok := v.(*string)
	if !ok {
		return errors.New("stringFormatter: target must be a *string")
	}
	*p = string(data)
	return nil
}

func Test_ReaderAndWriterWithJSONFormatterRoundTrip(t *testing.T) {
	ctx := t.Context()
	cp := fakezkafka.NewClientProvider()
	m := zkafka.FromFormatter(jsonFormatter{})

	writer, err := cp.Writer(ctx, zkafka.ProducerTopicConfig{ClientID: "x", Topic: "topic1", Marshaler: m})
	require.NoError(t, err)
	input := DummyMessage{A: "xxx"}
	_, err = writer.Write(ctx, input)
	require.NoError(t, err)

	rc := earliest("topic1")
	rc.Marshaler = m
	reader, err := cp.Reader(ctx, rc)
	require.NoError(t, err)
	msg, err := reader.Read(ctx)
	require.NoError(t, err)

	got := DummyMessage{}
	require.NoError(t, msg.Decode(&got))
	require.Equal(t, input, got)
}

func Test_ReaderDecodesWithItsOwnMarshalerNotTheWriters(t *testing.T) {
	ctx := t.Context()
	cp := fakezkafka.NewClientProvider()

	writer, err := cp.Writer(ctx, zkafka.ProducerTopicConfig{
		ClientID:  "x",
		Topic:     "topic1",
		Marshaler: zkafka.FromFormatter(stringFormatter{}),
	})
	require.NoError(t, err)
	_, err = writer.Write(ctx, "not json")
	require.NoError(t, err)

	rc := earliest("topic1")
	rc.Marshaler = zkafka.FromFormatter(jsonFormatter{})
	reader, err := cp.Reader(ctx, rc)
	require.NoError(t, err)
	msg, err := reader.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, []byte("not json"), msg.Value)

	got := DummyMessage{}
	var syntaxErr *json.SyntaxError
	require.ErrorAs(t, msg.Decode(&got), &syntaxErr)
}

func Test_ReaderMarshalerPrecedence(t *testing.T) {
	recorded := func(name string, calls *[]string) func([]byte, any) error {
		return func(data []byte, v any) error {
			*calls = append(*calls, name)
			return json.Unmarshal(data, v)
		}
	}
	type testCase struct {
		name   string
		config func(cfg *zkafka.ConsumerTopicConfig, calls *[]string)
		opts   func(calls *[]string) []zkafka.ReaderOption
		want   []string
	}
	for _, tc := range []testCase{
		{
			name: "config Unmarshal over config Marshaler",
			config: func(cfg *zkafka.ConsumerTopicConfig, calls *[]string) {
				cfg.Marshaler = zkafka.FromFormatter(stringFormatter{})
				cfg.Unmarshal = recorded("config.Unmarshal", calls)
			},
			want: []string{"config.Unmarshal"},
		},
		{
			name: "ReaderOption over config",
			config: func(cfg *zkafka.ConsumerTopicConfig, calls *[]string) {
				cfg.Unmarshal = recorded("config.Unmarshal", calls)
			},
			opts: func(calls *[]string) []zkafka.ReaderOption {
				return []zkafka.ReaderOption{func(s *zkafka.ReaderSettings) { s.Unmarshal = recorded("option.Unmarshal", calls) }}
			},
			want: []string{"option.Unmarshal"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cp := fakezkafka.NewClientProvider()
			writer, err := cp.Writer(ctx, zkafka.ProducerTopicConfig{ClientID: "x", Topic: "topic1"})
			require.NoError(t, err)
			_, err = writer.Write(ctx, DummyMessage{A: "xxx"})
			require.NoError(t, err)

			var calls []string
			rc := earliest("topic1")
			tc.config(&rc, &calls)
			var opts []zkafka.ReaderOption
			if tc.opts != nil {
				opts = tc.opts(&calls)
			}
			reader, err := cp.Reader(ctx, rc, opts...)
			require.NoError(t, err)
			msg, err := reader.Read(ctx)
			require.NoError(t, err)

			got := DummyMessage{}
			require.NoError(t, msg.Decode(&got))
			require.Equal(t, DummyMessage{A: "xxx"}, got)
			require.Equal(t, tc.want, calls)
		})
	}
}

func Test_WriteKeyHandlingMatchesZkafka(t *testing.T) {
	type testCase struct {
		name    string
		write   func(ctx context.Context, w zkafka.Writer) error
		wantKey *string
	}
	for _, tc := range []testCase{
		{
			name: "Write is keyless",
			write: func(ctx context.Context, w zkafka.Writer) error {
				_, err := w.Write(ctx, DummyMessage{A: "x"})
				return err
			},
			wantKey: nil,
		},
		{
			name: "WriteKey with an empty key keeps it",
			write: func(ctx context.Context, w zkafka.Writer) error {
				_, err := w.WriteKey(ctx, "", DummyMessage{A: "x"})
				return err
			},
			wantKey: new(""),
		},
		{
			name: "WriteKey",
			write: func(ctx context.Context, w zkafka.Writer) error {
				_, err := w.WriteKey(ctx, "k", DummyMessage{A: "x"})
				return err
			},
			wantKey: new("k"),
		},
		{
			name: "WriteRaw with a nil key is keyless",
			write: func(ctx context.Context, w zkafka.Writer) error {
				_, err := w.WriteRaw(ctx, nil, []byte(`{}`))
				return err
			},
			wantKey: nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cp := fakezkafka.NewClientProvider()
			writer, err := cp.Writer(ctx, zkafka.ProducerTopicConfig{ClientID: "x", Topic: "topic1"})
			require.NoError(t, err)
			require.NoError(t, tc.write(ctx, writer))

			stored, err := cp.MsgAtOffset(ctx, "topic1", 0)
			require.NoError(t, err)
			require.Equal(t, tc.wantKey, stored.Key)

			reader, err := cp.Reader(ctx, earliest("topic1"))
			require.NoError(t, err)
			read, err := reader.Read(ctx)
			require.NoError(t, err)
			require.Equal(t, tc.wantKey, read.Key)
		})
	}
}
