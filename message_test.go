package zkafka

import (
	"bytes"
	"context"
	"sync"
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/stretchr/testify/require"
)

func Test_makeProducerMessageRaw(t *testing.T) {
	defer recoverThenFail(t)
	type args struct {
		ctx         context.Context
		serviceName string
		topic       string
		key         *string
		value       []byte
	}
	tests := []struct {
		name       string
		args       args
		want       kafka.Message
		hasHeaders bool
	}{
		{
			name: "has formatter with valid input, no key, no partition",
			args: args{
				serviceName: "concierge/test/test_group",
				topic:       "test_topic",
				value:       []byte("string"),
			},
			want: kafka.Message{
				TopicPartition: kafka.TopicPartition{
					Topic: new("test_topic"),
					// this indicates any partition to confluent-kafka-go
					Partition: -1,
				},
				Opaque:  nil,
				Headers: nil,
			},
			hasHeaders: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer recoverThenFail(t)
			got := makeProducerMessageRaw(tt.args.ctx, tt.args.topic, tt.args.key, tt.args.value)
			require.Equal(t, tt.want.TopicPartition, got.TopicPartition)
			require.Equal(t, tt.want.Key, got.Key)
			require.Equal(t, tt.want.Key, got.Key)
			if tt.hasHeaders {
				require.NotEmpty(t, got.Headers)
			}
		})
	}
}

func TestMessage_Headers(t *testing.T) {
	type fields struct {
		msg kafka.Message
	}
	tests := []struct {
		name   string
		fields fields
		want   map[string][]byte
	}{
		{
			name:   "empty message",
			fields: fields{},
			want:   make(map[string][]byte),
		},
		{
			name: "msgs with headers",
			fields: fields{msg: kafka.Message{
				Headers: []kafka.Header{
					{
						Key:   "key1",
						Value: []byte("value1"),
					},
					{
						Key:   "key2",
						Value: []byte("value2"),
					},
				},
			}},
			want: map[string][]byte{
				"key1": []byte("value1"),
				"key2": []byte("value2"),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer recoverThenFail(t)
			got := headers(tt.fields.msg)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestMessage_Decode(t *testing.T) {
	type fields struct {
		value []byte
		fmt   Marshaler
	}
	type args struct {
		v any
	}
	tests := []struct {
		name    string
		fields  fields
		args    args
		wantErr bool
	}{
		{
			name:    "empty message, empty input => error",
			fields:  fields{},
			args:    args{},
			wantErr: true,
		},
		{
			name: "valid message, no formatter, empty input => error",
			fields: fields{
				value: []byte("test"),
			},
			args:    args{},
			wantErr: true,
		},
		{
			name: "valid message, formatter, empty input => error",
			fields: fields{
				value: []byte("test"),
				fmt:   FromCodec(stringFormatter{}),
			},
			args:    args{},
			wantErr: true,
		},
		{
			name: "valid message, formatter, valid input => no error",
			fields: fields{
				value: []byte("test"),
				fmt:   FromCodec(stringFormatter{}),
			},
			args: args{
				v: &bytes.Buffer{},
			},
			wantErr: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer recoverThenFail(t)
			m := Message{
				Value:     tt.fields.value,
				Marshaler: tt.fields.fmt,
			}
			err := m.Decode(tt.args.v)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestMessage_Done(t *testing.T) {
	type fields struct {
		Key     *string
		Headers map[string][]byte
		value   []byte
		fmt     Codec
		doneSig chan bool
	}
	tests := []struct {
		name   string
		fields fields
	}{
		{
			name: "multiple calls to done",
			fields: fields{
				doneSig: make(chan bool, 1),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer recoverThenFail(t)
			isCalled := false
			m := &Message{
				Key:       tt.fields.Key,
				Headers:   tt.fields.Headers,
				Value:     tt.fields.value,
				Marshaler: FromCodec(tt.fields.fmt),
				DoneFunc: func(ctx context.Context) {
					isCalled = true
				},
			}
			// call done multiple times and function should still return
			var wg sync.WaitGroup
			wg.Add(3)
			for range 3 {
				go func() {
					defer wg.Done()
					m.DoneWithContext(context.Background())
				}()
			}
			wg.Wait()
			require.True(t, isCalled, "doneFunc should have been called at least once")
		})
	}
}

func Test_addHeaders(t *testing.T) {
	defer recoverThenFail(t)
	type args struct {
		kafkaMessage kafka.Message
		headers      map[string][]byte
	}
	tests := []struct {
		name string
		args args
		want kafka.Message
	}{
		{
			name: "populated RequestContext",
			args: args{
				kafkaMessage: kafka.Message{},
				headers: map[string][]byte{
					"x-b3-traceid":        []byte("2"),
					"x-request-id":        []byte("1"),
					"x-user-id":           []byte("userID1"),
					"x-application-trail": []byte("trail"),
				},
			},
			want: kafka.Message{
				Headers: []kafka.Header{
					{
						Key:   "x-b3-traceid",
						Value: []byte("2"),
					},
					{
						Key:   "x-request-id",
						Value: []byte("1"),
					},
					{
						Key:   "x-user-id",
						Value: []byte("userID1"),
					},
					{
						Key:   "x-application-trail",
						Value: []byte("trail"),
					},
				},
			},
		},
		{
			name: "conflicting-fields-are-overwritten",
			args: args{
				kafkaMessage: kafka.Message{
					Headers: []kafka.Header{
						{
							Key:   "x-request-id",
							Value: []byte("999"),
						},
						{
							Key:   "extra-header",
							Value: []byte("77"),
						},
					},
				},
				headers: map[string][]byte{
					"x-b3-traceid":        []byte("2"),
					"x-request-id":        []byte("1"),
					"x-user-id":           []byte("userID1"),
					"x-application-trail": []byte("trail"),
				},
			},
			want: kafka.Message{
				Headers: []kafka.Header{
					{
						Key:   "x-b3-traceid",
						Value: []byte("2"),
					},
					{
						Key:   "x-request-id",
						Value: []byte("1"),
					},
					{
						Key:   "x-user-id",
						Value: []byte("userID1"),
					},
					{
						Key:   "x-application-trail",
						Value: []byte("trail"),
					},
					{
						Key:   "extra-header",
						Value: []byte("77"),
					},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer recoverThenFail(t)

			got := addHeaders(tt.args.kafkaMessage, tt.args.headers)

			require.ElementsMatch(t, tt.want.Headers, got.Headers, "RecordHeaders do not match")
		})
	}
}

func TestMessage_Decode_NilMarshalerDecodesJSON(t *testing.T) {
	// arrange
	m := &Message{Value: []byte(`{"name":"asif","age":30}`)}

	// act
	var got testJSONEvent
	err := m.Decode(&got)

	// assert
	require.NoError(t, err)
	require.Equal(t, testJSONEvent{Name: "asif", Age: 30}, got)
}

func TestMessage_Decode_PassesTopicToMarshaler(t *testing.T) {
	// arrange
	var gotTopic string
	m := &Message{
		Topic:     "orders",
		Value:     []byte("payload"),
		Marshaler: topicRecorder{topic: &gotTopic},
	}

	// act
	err := m.Decode(new(string))

	// assert
	require.NoError(t, err)
	require.Equal(t, "orders", gotTopic)
}

func TestMessage_Done_NilDoneFuncAndNilMessageAreNoOps(t *testing.T) {
	// arrange
	var nilMessage *Message
	noDoneFunc := &Message{}

	// act and assert
	require.NotPanics(t, func() {
		nilMessage.Done()
		nilMessage.DoneWithContext(context.Background())
		noDoneFunc.Done()
	})
}

// topicRecorder is a Marshaler that records the topic of the last Unmarshal request.
type topicRecorder struct{ topic *string }

func (topicRecorder) Marshal(MarshalRequest) ([]byte, error) { return nil, nil }

func (r topicRecorder) Unmarshal(req UnmarshalRequest) error {
	*r.topic = req.Topic
	return nil
}
