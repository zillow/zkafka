package fakezkafka

import (
	"context"
	"sync"
	"time"

	"github.com/zillow/zkafka/v3"
)

var _ zkafka.Reader = (*Reader)(nil)

// Reader is an in memory reader used for test purposed. It can simulate client processing and committing.
// It tracks its own offsets (which simulates a kafka consumer) and allows committed messages to deviate from consumed messages,
// only reconciling on commit. A reader can subscribe to multiple topics.
type Reader struct {
	mtx                    sync.Mutex
	config                 zkafka.ConsumerTopicConfig
	cp                     *ClientProvider
	lastSelectedTopicIndex int
	topics                 []string
	topicsToOffset         map[string]int
	readTimeout            time.Duration
	isClosed               bool
	marshaler              zkafka.Marshaler
}

func newReader(config zkafka.ConsumerTopicConfig, cp *ClientProvider, topicsToOffset map[string]int, readTimeout time.Duration, marshaler zkafka.Marshaler) *Reader {
	return &Reader{config: config, cp: cp, topicsToOffset: topicsToOffset, readTimeout: readTimeout, topics: getTopics(config), marshaler: marshaler}
}

// Read returns a zkafka.Message if there are any to be consumed on the topic. It also cycles through the topics, meaning
// a subsequent read will read from the next subscribed topic.
func (r *Reader) Read(ctx context.Context) (*zkafka.Message, error) {
	r.mtx.Lock()
	defer r.mtx.Unlock()

	topic := r.getAndCycleTopic()
	offset := r.topicsToOffset[topic]
	msg, err := r.cp.read(ctx, r.config.GroupID, topic, offset)
	if err != nil {
		return nil, err
	}
	if msg == nil {
		<-time.After(r.readTimeout)
		return nil, nil
	}
	r.topicsToOffset[topic]++
	msg.Marshaler = r.marshaler

	return msg, nil
}

func (r *Reader) Close() error {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	r.isClosed = true
	return nil
}

func (r *Reader) Subscribe(_ context.Context) error {
	return nil
}

// Assignments returns the assignments for a reader. fakezkafka simulates topics that have a single partition
func (r *Reader) Assignments(_ context.Context) ([]zkafka.Assignment, error) {
	topics := getTopics(r.config)
	ret := make([]zkafka.Assignment, 0, len(topics))
	for _, t := range topics {
		ret = append(ret, zkafka.Assignment{
			Partition: 0,
			Topic:     t,
		})
	}

	return ret, nil
}

func (r *Reader) getAndCycleTopic() string {
	index := (r.lastSelectedTopicIndex + 1) % len(r.topics)
	currentTopic := r.topics[index]
	r.lastSelectedTopicIndex = index
	return currentTopic
}

func getTopics(p zkafka.ConsumerTopicConfig) []string {
	topics := make([]string, 0, len(p.Topics)+1)
	if p.Topic != "" {
		topics = append(topics, p.Topic)
	}
	topics = append(topics, p.Topics...)

	return topics
}

// readerMarshaler resolves the marshaler a reader decodes with, using the same precedence as zkafka's reader:
// ReaderOption settings over the topic config, and Unmarshal over Marshaler over JSON.
func readerMarshaler(config zkafka.ConsumerTopicConfig, opts []zkafka.ReaderOption) zkafka.Marshaler {
	s := zkafka.ReaderSettings{Marshaler: config.Marshaler, Unmarshal: config.Unmarshal}
	for _, opt := range opts {
		if opt != nil {
			opt(&s)
		}
	}
	base := s.Marshaler
	if base == nil {
		base = zkafka.FromFormatter(jsonFormatter{})
	}
	if s.Unmarshal == nil {
		return base
	}
	return unmarshalOverride{Marshaler: base, unmarshal: s.Unmarshal}
}

type unmarshalOverride struct {
	zkafka.Marshaler
	unmarshal func(data []byte, v any) error
}

func (u unmarshalOverride) Unmarshal(req zkafka.UnmarshalRequest) error {
	return u.unmarshal(req.Data, req.Target)
}
