package zkafka

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// Message is a kafka message read by a Reader. Readers fill every field. Tests can construct one directly,
// typically setting Value (or encoding a value into it), Topic and, when the code under test calls Done,
// DoneFunc.
type Message struct {
	// Key is the message key, or nil when the message has none. The two differ: kafka assigns a keyless message
	// a partition round-robin, while an empty key is hashed like any other key.
	Key       *string
	Headers   map[string][]byte
	Offset    int64
	Partition int32
	Topic     string
	GroupID   string
	TimeStamp time.Time
	// Value is the kafka message value.
	Value []byte
	// Marshaler decodes Value in Decode. Nil means JSON, FromCodec(JSONCodec{}).
	Marshaler Marshaler
	// DoneFunc is called once, by the first call to Done or DoneWithContext, to mark the message processed.
	// Readers set it to commit the message's offset. Nil means Done does nothing.
	DoneFunc func(ctx context.Context)

	// topicPartition is the confluent partition and offset a Reader read the message from, used to track
	// in-flight work for commits.
	topicPartition kafka.TopicPartition
	doneOnce       sync.Once
}

// DoneWithContext is used to alert that message processing has completed.
// This marks the message offset to be committed
func (m *Message) DoneWithContext(ctx context.Context) {
	if m == nil {
		return
	}
	m.doneOnce.Do(func() {
		if m.DoneFunc != nil {
			m.DoneFunc(ctx)
		}
	})
}

// Done is used to alert that message processing has completed.
// This marks the message offset to be committed
func (m *Message) Done() {
	if m == nil {
		return
	}
	m.DoneWithContext(context.Background())
}

// Decode reads message data and stores it in the value pointed to by v.
// Decode decodes Value into v with the message's Marshaler, or JSON when Marshaler is nil.
func (m *Message) Decode(v any) error {
	if m.Value == nil {
		return errors.New("message is empty")
	}
	marshaler := m.Marshaler
	if marshaler == nil {
		marshaler = defaultMarshaler()
	}
	return marshaler.Unmarshal(UnmarshalRequest{
		Topic:  m.Topic,
		Data:   m.Value,
		Target: v,
	})
}

func makeProducerMessageRaw(_ context.Context, topic string, key *string, value []byte) kafka.Message {
	kafkaMessage := kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic:     &topic,
			Partition: kafka.PartitionAny,
		},
		Value: value,
	}

	if key != nil {
		kafkaMessage.Key = []byte(*key)
	}
	return kafkaMessage
}

func addHeaders(kafkaMessage kafka.Message, headers map[string][]byte) kafka.Message {
	for k, v := range headers {
		addStringAttribute(&kafkaMessage, k, v)
	}
	return kafkaMessage
}

// addStringAttribute updates a kafka message header in place if the key exists already.
// If the key does not exist, it appends a new header.
func addStringAttribute(msg *kafka.Message, k string, v []byte) {
	for i, h := range msg.Headers {
		if h.Key == k {
			msg.Headers[i].Value = v
			return
		}
	}
	msg.Headers = append(msg.Headers, kafka.Header{Key: k, Value: v})
}

// Headers extracts metadata from kafka message and stores it in a basic map
func headers(msg kafka.Message) map[string][]byte {
	res := make(map[string][]byte)
	for _, h := range msg.Headers {
		res[h.Key] = h.Value
	}
	return res
}

// Response is a kafka response with the Partition where message was sent to along with its assigned Offset
type Response struct {
	Partition int32
	Offset    int64
}
