// Package fakezkafka is an in-memory zkafka.ClientProvider for tests. Each topic is an ordered slice of messages,
// which behaves like a kafka topic with a single partition. See the README for its fidelity limitations.
package fakezkafka

import (
	"context"
	jsonv1 "encoding/json"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"sync"
	"time"

	"github.com/zillow/zkafka/v3"
	"go.opentelemetry.io/otel/propagation"
)

var _ zkafka.ClientProvider = (*ClientProvider)(nil)

// ClientProvider implements the same interface as zkafka.ClientProvider and provides a drop in replacement for testing.
// It creates Readers and Writers which can advance offsets. It creates in memory representations of topics which have a single partition.
// It can't simulate things like network latency, or rebalancing events, but it can be useful when a higher kafka fidelity is needed for stream processing tests
type ClientProvider struct {
	mtx         sync.RWMutex
	topicToData map[string]*topicData
	p           propagation.TextMapPropagator
}

func NewClientProvider() *ClientProvider {
	return &ClientProvider{
		mtx:         sync.RWMutex{},
		topicToData: map[string]*topicData{},
		p: propagation.NewCompositeTextMapPropagator(
			propagation.TraceContext{},
			propagation.Baggage{},
		),
	}
}

// Reader returns a reader for a group for a topic that is set to consume from the beginning of the topic or the end per the provided
// ConsumerTopicConfig also creates a reader with a default readTimeout of 100 milliseconds.
func (c *ClientProvider) Reader(ctx context.Context, topicConfig zkafka.ConsumerTopicConfig, opts ...zkafka.ReaderOption) (zkafka.Reader, error) {
	c.mtx.Lock()
	defer c.mtx.Unlock()

	for _, t := range getTopics(topicConfig) {
		td := c.getTopicData(ctx, t)
		gd := td.GroupData(ctx, topicConfig.GroupID)
		if gd.reader != nil && !gd.reader.isClosed {
			return gd.reader, nil
		}
	}

	initialOffset := c.getInitialOffset(ctx, topicConfig)
	readTimeout := time.Millisecond * 100
	if topicConfig.ReadTimeoutMillis != nil {
		readTimeout = time.Millisecond * time.Duration(*topicConfig.ReadTimeoutMillis)
	}
	reader := newReader(topicConfig, c, initialOffset, readTimeout, readerMarshaler(topicConfig, opts))
	for _, t := range getTopics(topicConfig) {
		td := c.getTopicData(ctx, t)
		gd := td.GroupData(ctx, topicConfig.GroupID)
		gd.reader = reader
	}

	return reader, nil
}

func (c *ClientProvider) Writer(ctx context.Context, topicConfig zkafka.ProducerTopicConfig, _ ...zkafka.WriterOption) (zkafka.Writer, error) {
	c.mtx.Lock()
	defer c.mtx.Unlock()

	td := c.getTopicData(ctx, topicConfig.Topic)
	if td.writer != nil {
		return td.writer, nil
	}
	td.writer = &Writer{
		config: topicConfig,
		cp:     c,
	}

	return td.writer, nil
}

func (c *ClientProvider) Close() error {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	var errs []error
	for _, td := range c.topicToData {
		td.writer.Close()
		for _, gd := range td.groupToGroupData {
			if gd.reader != nil {
				errs = append(errs, gd.reader.Close())
			}
		}
	}

	return errors.Join(errs...)
}

// TopicMessages returns all the messages written to a specific topic
func (c *ClientProvider) TopicMessages(ctx context.Context, topicName string) []*zkafka.Message {
	c.mtx.Lock()
	defer c.mtx.Unlock()

	td := c.getTopicData(ctx, topicName)
	messages := make([]*zkafka.Message, 0, len(td.msgs))
	for i, x := range td.msgs {
		messages = append(messages, x.get(topicName, i, func() {}))
	}

	return messages
}

// GroupOffset returns the committed offset for a particular group for a topic. If message{offset=99} was the last processed
// and marked done, then this method would return 100 as in kafka the committed offset is the one you want to consumer on a subsequent read
func (c *ClientProvider) GroupOffset(ctx context.Context, topicName, groupID string) int {
	c.mtx.Lock()
	defer c.mtx.Unlock()

	td := c.getTopicData(ctx, topicName)
	gd := td.GroupData(ctx, groupID)

	return gd.offset
}

// MsgAtOffset returns the zkafka.Message associated with an offset. This method doesn't take a partition as the library
// assumes all topics are a single partition.
func (c *ClientProvider) MsgAtOffset(ctx context.Context, topicName string, offset int) (*zkafka.Message, error) {
	messages := c.TopicMessages(ctx, topicName)
	if offset >= len(messages) {
		return nil, errors.New("offset out of bounds")
	}

	return messages[offset], nil
}

func (c *ClientProvider) SetWriteError(ctx context.Context, topicName string, errCreator WriteErrorCallback) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	td := c.getTopicData(ctx, topicName)
	td.writeErrCallback = errCreator
}

func (c *ClientProvider) SetReadError(ctx context.Context, topicName string, errCreator ReadErrorCallback) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	td := c.getTopicData(ctx, topicName)
	td.readErrCallback = errCreator
}

func (c *ClientProvider) getInitialOffset(ctx context.Context, topicConfig zkafka.ConsumerTopicConfig) map[string]int {
	topicToOffset := map[string]int{}
	for _, t := range getTopics(topicConfig) {
		td := c.getTopicData(ctx, t)
		gd := td.GroupData(ctx, topicConfig.GroupID)
		// if this group has a committed offset, then pick up where you left off
		if gd.offset != 0 {
			topicToOffset[t] = gd.offset
			continue
		}
		if v, ok := topicConfig.AdditionalProps["auto.offset.reset"]; ok {
			if v == "smallest" || v == "earliest" || v == "beginning" {
				topicToOffset[t] = 0
				continue
			}
		}
		topicToOffset[t] = int(c.lastOffset(ctx, t)) + 1
	}

	return topicToOffset
}

func (c *ClientProvider) read(ctx context.Context, groupID, topicName string, offset int) (*zkafka.Message, error) {
	c.mtx.Lock()
	defer c.mtx.Unlock()

	td := c.getTopicData(ctx, topicName)

	if td.readErrCallback != nil {
		err := td.readErrCallback(groupID, topicName, offset)
		if err != nil {
			return nil, err
		}
	}

	if len(td.msgs) <= offset {
		return nil, nil
	}
	mHolder := td.msgs[offset]

	msg := mHolder.get(topicName, offset, func() {
		c.commitOffset(ctx, topicName, groupID, offset)
	})

	return msg, nil
}

func (c *ClientProvider) write(ctx context.Context, key *string, value any, config zkafka.ProducerTopicConfig, opts []zkafka.WriteOption) (zkafka.Response, error) {
	raw, err := marshal(config, value)
	if err != nil {
		return zkafka.Response{}, err
	}

	return c.writeMsg(ctx, key, value, raw, config, opts)
}

func (c *ClientProvider) writeRaw(ctx context.Context, key *string, value []byte, config zkafka.ProducerTopicConfig, opts []zkafka.WriteOption) (zkafka.Response, error) {
	return c.writeMsg(ctx, key, value, value, config, opts)
}

func (c *ClientProvider) writeMsg(ctx context.Context, key *string, value any, raw []byte, config zkafka.ProducerTopicConfig, opts []zkafka.WriteOption) (zkafka.Response, error) {
	c.mtx.Lock()
	defer c.mtx.Unlock()

	// writeRaw doesn't need the writer's marshaler for serialization. For convenience, it's attached to the message so Decode works without using a Reader
	// (TopicMessages, MsgAtOffset). Reader.Read replaces it with the reader's marshaler, as a real kafka consumer would.
	mHolder := message{
		key:       key,
		value:     raw,
		marshaler: config.Marshaler,
		timeStamp: time.Now(),
		headers:   zkafka.NewWriteSettings(opts...).Headers,
	}
	if mHolder.headers == nil {
		mHolder.headers = map[string]string{}
	}
	// As in zkafka's writer, the propagator injects after the write option headers, replacing any with the same key.
	carrier := kMsgCarrier{msg: &mHolder}
	c.p.Inject(ctx, &carrier)

	td := c.getTopicData(ctx, config.Topic)

	if td.writeErrCallback != nil {
		if err := td.writeErrCallback(key, value, config); err != nil {
			return zkafka.Response{}, err
		}
	}

	td.msgs = append(td.msgs, mHolder)
	c.topicToData[config.Topic].msgs = td.msgs

	return zkafka.Response{
		Partition: 0,
		Offset:    c.lastOffset(ctx, config.Topic),
	}, nil
}

// marshal encodes value with the same precedence as zkafka's writer: Marshal callback, then Marshaler, then JSON.
func marshal(config zkafka.ProducerTopicConfig, value any) ([]byte, error) {
	if config.Marshal != nil {
		return config.Marshal(value)
	}
	m := config.Marshaler
	if m == nil {
		m = zkafka.FromFormatter(jsonFormatter{})
	}

	return m.Marshal(zkafka.MarshalRequest{Topic: config.Topic, Value: value})
}

func (c *ClientProvider) getTopicData(_ context.Context, topic string) *topicData {
	if _, ok := c.topicToData[topic]; ok {
		return c.topicToData[topic]
	}
	c.topicToData[topic] = &topicData{
		msgs:             []message{},
		groupToGroupData: map[string]*groupData{},
	}

	return c.topicToData[topic]
}

func (c *ClientProvider) lastOffset(ctx context.Context, topicName string) int64 {
	td := c.getTopicData(ctx, topicName)
	return int64(len(td.msgs)) - 1
}

func (c *ClientProvider) commitOffset(ctx context.Context, topic, groupID string, offset int) {
	c.mtx.Lock()
	defer c.mtx.Unlock()

	td := c.getTopicData(ctx, topic)
	gd := td.GroupData(ctx, groupID)
	if gd.offset > offset {
		return
	}
	gd.offset = offset + 1
}

// topicData is an internal datastructure that tracks messages written to topic
// as well as where groups are in the process of reading that topic
type topicData struct {
	mtx              sync.Mutex
	msgs             []message
	groupToGroupData map[string]*groupData
	writer           *Writer
	// writeErrCallback is a function which allows errors to be produced when writing to a topic.
	// Allows for further simulation of error conditions
	writeErrCallback WriteErrorCallback
	// readErrCallback is a function which allows errors to be produced when reading from a topic.
	// Allows for further simulation of error conditions
	readErrCallback ReadErrorCallback
}

// GroupData returns the group data for a specific group id. If none exists a zero value groupData
// is created and returned
func (c *topicData) GroupData(_ context.Context, groupID string) *groupData {
	c.mtx.Lock()
	defer c.mtx.Unlock()

	if _, ok := c.groupToGroupData[groupID]; ok {
		return c.groupToGroupData[groupID]
	}
	c.groupToGroupData[groupID] = &groupData{
		offset: 0,
		reader: nil,
	}

	return c.groupToGroupData[groupID]
}

// groupData monitors the offset a particular reader is at along with the reader who is responsible
// for a group
type groupData struct {
	offset int
	reader *Reader
}

type (
	WriteErrorCallback func(key *string, value any, config zkafka.ProducerTopicConfig) error
	ReadErrorCallback  func(groupId, topicName string, offset int) error
)

// jsonFormatter mirrors zkafka's default JSON marshaler, which Message.Decode uses when a message has no Marshaler.
type jsonFormatter struct{}

var jsonOptions = json.JoinOptions(
	jsonv1.DefaultOptionsV1(),
	jsontext.AllowInvalidUTF8(false),
	jsontext.AllowDuplicateNames(false),
)

func (jsonFormatter) Marshal(v any) ([]byte, error) {
	return json.Marshal(v, jsonOptions)
}

func (jsonFormatter) Unmarshal(data []byte, v any) error {
	return json.Unmarshal(data, v, jsonOptions)
}
