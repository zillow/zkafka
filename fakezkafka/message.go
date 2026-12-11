package fakezkafka

import (
	"context"
	"time"

	"github.com/zillow/zkafka/v3"
)

// message wraps message content and allows for the zkafka.Message creation
// to be deferred until a later point. This is important so that dynamic information can be passed and used
// during commit (like groupID to advance the proper group's offset)
type message struct {
	key       *string
	value     []byte
	headers   map[string]string
	marshaler zkafka.Marshaler
	timeStamp time.Time
}

// get creates a zkafka.Message located at topic/offset (partition 0) whose DoneFunc calls onDone
func (m message) get(topic string, offset int, onDone func()) *zkafka.Message {
	headers := make(map[string][]byte, len(m.headers))
	for k, v := range m.headers {
		headers[k] = []byte(v)
	}

	return &zkafka.Message{
		Topic:     topic,
		Partition: 0,
		Offset:    int64(offset),
		Key:       m.key,
		Value:     m.value,
		Headers:   headers,
		Marshaler: m.marshaler,
		TimeStamp: m.timeStamp,
		DoneFunc: func(context.Context) {
			onDone()
		},
	}
}
