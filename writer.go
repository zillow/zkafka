package zkafka

//go:generate mockgen -package mock_confluent -destination=./mocks/confluent/kafka_producer.go . KafkaProducer

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.25.0"
	"go.opentelemetry.io/otel/trace"
)

// Writer is the convenient interface for kafka KWriter
type Writer interface {
	// Write sends messages to kafka with message key set as nil.
	// The value arg passed to this method is marshaled by
	// the configured marshaler and used as the kafka message's value
	Write(ctx context.Context, value any, opts ...func(*WriteOption)) (Response, error)
	// WriteKey send message to kafka with a defined keys.
	// The value arg passed to this method is marshaled by
	// the configured marshaler and used as the kafka message's value
	WriteKey(ctx context.Context, key string, value any, opts ...func(*WriteOption)) (Response, error)
	// WriteRaw sends messages to kafka. The caller is responsible for marshaling the data themselves.
	WriteRaw(ctx context.Context, key *string, value []byte, opts ...func(*WriteOption)) (Response, error)
	Close()
}

// static type checking for the convenient Writer interface
var _ Writer = (*KWriter)(nil)

type KafkaProducer interface {
	Produce(msg *kafka.Message, deliveryChan chan kafka.Event) error
	Close()
}

var _ KafkaProducer = (*kafka.Producer)(nil)

// KWriter is a kafka producer. KWriter should be initialized from the Client to be usable
type KWriter struct {
	mu          sync.Mutex
	producer    KafkaProducer
	topicConfig ProducerTopicConfig
	marshaler   Marshaler
	logger      Logger
	tracer      trace.Tracer
	p           propagation.TextMapPropagator
	lifecycle   LifecycleHooks
	isClosed    bool
}

type keyValuePair struct {
	key   *string
	value any
}

type writerArgs struct {
	cfg              Config
	pCfg             ProducerTopicConfig
	producerProvider confluentProducerProvider
	marshaler        Marshaler
	l                Logger
	t                trace.Tracer
	p                propagation.TextMapPropagator
	hooks            LifecycleHooks
	opts             []WriterOption
}

func newWriter(args writerArgs) (*KWriter, error) {
	conf := args.cfg
	topicConfig := args.pCfg
	producer := args.producerProvider
	marshaler := args.marshaler

	confluentConfig, err := makeProducerConfig(conf, topicConfig)
	if err != nil {
		return nil, err
	}

	p, err := producer(confluentConfig)
	if err != nil {
		return nil, err
	}

	w := &KWriter{
		producer:    p,
		topicConfig: topicConfig,
		marshaler:   marshaler,
		logger:      args.l,
		tracer:      args.t,
		p:           args.p,
		lifecycle:   args.hooks,
	}
	s := WriterSettings{}
	for _, opt := range args.opts {
		opt(&s)
	}
	if s.DisableTracePropagation {
		w.p = nil
	}
	if s.marshaler != nil {
		w.marshaler = s.marshaler
	}
	return w, nil
}

// Write sends messages to kafka with message key set as nil.
// The value arg passed to this method is marshaled by
// the configured marshaler and used as the kafka message's value
func (w *KWriter) Write(ctx context.Context, value any, opts ...func(*WriteOption)) (Response, error) {
	return w.write(ctx, keyValuePair{value: value}, opts...)
}

// WriteKey send message to kafka with a defined keys.
// The value arg passed to this method is marshaled by
// the configured marshaler and used as the kafka message's value
func (w *KWriter) WriteKey(ctx context.Context, key string, value any, opts ...func(*WriteOption)) (Response, error) {
	return w.write(ctx, keyValuePair{
		key:   &key,
		value: value,
	}, opts...)
}

// WriteRaw allows you to write messages using a lower level API than Write and WriteKey.
// WriteRaw raw doesn't use a marshaler to marshal the value data and instead takes the bytes as is and places them
// as the value for the kafka message
// It's convenient for forwarding message in dead letter operations.
func (w *KWriter) WriteRaw(ctx context.Context, key *string, value []byte, opts ...func(*WriteOption)) (Response, error) {
	kafkaMessage := makeProducerMessageRaw(ctx, w.topicConfig.Topic, key, value)
	NewWriteOption(opts...).apply(&kafkaMessage)
	if w.lifecycle.PreWrite != nil {
		resp, err := w.lifecycle.PreWrite(ctx, LifecyclePreWriteMeta{})
		if err != nil {
			w.logger.Warnw(ctx, "Lifecycle pre-write failed", "error", err)
		}
		kafkaMessage = addHeaders(kafkaMessage, resp.Headers)
	}

	w.logger.Debugw(ctx, "write message", "message", kafkaMessage)
	span := w.startSpan(ctx, &kafkaMessage)
	defer span.End()

	deliveryChan := make(chan kafka.Event)
	begin := time.Now()
	err := w.producer.Produce(&kafkaMessage, deliveryChan)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return Response{}, fmt.Errorf("error writing message: %w", err)
	}
	// wait on callback channel for kafka broker to ack written message
	e := <-deliveryChan

	w.lifecyclePostAck(ctx, begin)

	m, ok := e.(*kafka.Message)
	if !ok {
		return Response{}, errors.New("unexpected message delivered on kafka delivery channel")
	}

	span.SetAttributes(
		semconv.MessagingMessageIDKey.Int64(int64(m.TopicPartition.Offset)),
		semconv.MessagingKafkaDestinationPartitionKey.Int64(int64(m.TopicPartition.Partition)),
	)

	if m.TopicPartition.Error != nil {
		w.logger.Debugw(ctx, "Delivery failed", "error", m.TopicPartition.Error)
		return Response{}, fmt.Errorf("failed to produce kafka message: %w", m.TopicPartition.Error)
	}
	return Response{Partition: m.TopicPartition.Partition, Offset: int64(m.TopicPartition.Offset)}, nil
}

func (w *KWriter) lifecyclePostAck(ctx context.Context, begin time.Time) {
	if w.lifecycle.PostAck != nil {
		lcMeta := LifecyclePostAckMeta{
			Topic:       w.topicConfig.Topic,
			ProduceTime: begin,
		}

		if err := w.lifecycle.PostAck(ctx, lcMeta); err != nil {
			w.logger.Warnw(ctx, "Lifecycle post-ack failed", "error", err, "meta", lcMeta)
		}
	}
}

func (w *KWriter) startSpan(ctx context.Context, msg *kafka.Message) spanWrapper {
	if msg == nil || w.tracer == nil {
		return spanWrapper{}
	}
	topic := ""
	if msg.TopicPartition.Topic != nil {
		topic = *msg.TopicPartition.Topic
	}

	opts := []trace.SpanStartOption{
		trace.WithAttributes(
			semconv.MessagingOperationPublish,
			semconv.MessagingDestinationName(topic),
			semconv.MessagingKafkaMessageKey(string(msg.Key)),
			semconv.MessagingKafkaMessageOffset(int(msg.TopicPartition.Offset)),
			semconv.MessagingKafkaDestinationPartition(int(msg.TopicPartition.Partition)),
		),
		trace.WithSpanKind(trace.SpanKindProducer),
	}

	operationName := "zkafka.write"
	ctx, span := w.tracer.Start(ctx, operationName, opts...)

	// Inject the current span into the original message, so it can be used to
	// propagate the span.
	if w.p != nil {
		carrier := &kMsgCarrier{msg: msg}
		w.p.Inject(ctx, carrier)
	}
	return spanWrapper{span: span}
}

func (w *KWriter) write(ctx context.Context, msg keyValuePair, opts ...func(*WriteOption)) (Response, error) {
	value, err := w.marshal(ctx, msg.value)
	if err != nil {
		return Response{}, err
	}

	return w.WriteRaw(ctx, msg.key, value, opts...)
}

func (w *KWriter) marshal(_ context.Context, value any) ([]byte, error) {
	if w.marshaler == nil {
		return nil, errors.New("no marshaler configured for writer")
	}
	return w.marshaler.Marshal(MarshalRequest{
		Topic: w.topicConfig.Topic,
		Value: value,
	})
}

// Close terminates the writer gracefully and mark it as closed
func (w *KWriter) Close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.producer.Close()
	w.isClosed = true
}

type WriterSettings struct {
	marshaler               Marshaler
	DisableTracePropagation bool
}

// WriterOption is a function that modify the writer configurations
type WriterOption func(*WriterSettings)

// WMarshalerOption overrides the topic config's marshaler for this writer.
func WMarshalerOption(marshaler Marshaler) WriterOption {
	return func(s *WriterSettings) {
		if marshaler != nil {
			s.marshaler = marshaler
		}
	}
}

// WCodecOption overrides the topic config's marshaler for this writer with FromCodec(codec), for example a zfmt
// formatter.
func WCodecOption(codec Codec) WriterOption {
	return WMarshalerOption(FromCodec(codec))
}

// WriteOption holds the options of a single write, built from the option functions passed to Write, WriteKey and
// WriteRaw. Its fields are exported so other Writer implementations, such as in-memory test fakes, can see what a
// caller asked for.
type WriteOption struct {
	// Headers are added to the kafka message, replacing any header with the same key.
	Headers map[string]string
}

// NewWriteOption applies opts in order and returns the resulting WriteOption. Nil functions are skipped. Writer
// implementations use it to read the options passed to a write.
func NewWriteOption(opts ...func(*WriteOption)) WriteOption {
	var o WriteOption
	for _, opt := range opts {
		if opt != nil {
			opt(&o)
		}
	}
	return o
}

// WithHeaders adds headers to the written message. When several options set the same header, the last one wins.
func WithHeaders(headers map[string]string) func(*WriteOption) {
	return func(o *WriteOption) {
		if len(headers) == 0 {
			return
		}
		if o.Headers == nil {
			o.Headers = make(map[string]string, len(headers))
		}
		maps.Copy(o.Headers, headers)
	}
}

// apply sets o's headers on msg, replacing headers with the same key.
func (o WriteOption) apply(msg *kafka.Message) {
	for k, v := range o.Headers {
		addStringAttribute(msg, k, []byte(v))
	}
}
