package zkafka

//go:generate mockgen -package=mock_zkafka -destination=./mocks/mock_client.go -source=./client.go

import (
	"context"
	"sync"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// ClientProvider is the convenient interface for kafka Client
type ClientProvider interface {
	Reader(ctx context.Context, topicConfig ConsumerTopicConfig, opts ...ReaderOption) (Reader, error)
	Writer(ctx context.Context, topicConfig ProducerTopicConfig, opts ...WriterOption) (Writer, error)
	Close() error
}

// static type checking for the convenient Writer interface
var _ ClientProvider = (*Client)(nil)

// instrumentationName is the OTel instrumentation scope of zkafka's spans. It follows the module path, so it changed
// from github.com/zillow/zkafka/v2 in v3.
const instrumentationName = "github.com/zillow/zkafka/v3"

// Client helps instantiate usable readers and writers
type Client struct {
	mu          sync.RWMutex
	conf        Config
	readers     map[string]*KReader
	writers     map[string]*KWriter
	logger      Logger
	lifecycle   LifecycleHooks
	groupPrefix string
	tp          trace.TracerProvider
	p           propagation.TextMapPropagator

	producerProvider confluentProducerProvider
	consumerProvider confluentConsumerProvider
}

// NewClient instantiates a kafka client to get readers and writers
func NewClient(conf Config, opts ...ClientOption) *Client {
	s := ClientSettings{
		Logger: NoopLogger{},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&s)
		}
	}
	if s.Logger == nil {
		s.Logger = NoopLogger{}
	}

	c := &Client{
		conf:             conf,
		readers:          make(map[string]*KReader),
		writers:          make(map[string]*KWriter),
		logger:           s.Logger,
		lifecycle:        s.LifecycleHooks,
		groupPrefix:      s.KafkaGroupPrefix,
		tp:               s.TracerProvider,
		p:                s.TextMapPropagator,
		producerProvider: defaultConfluentProducerProvider{}.NewProducer,
		consumerProvider: defaultConfluentConsumerProvider{}.NewConsumer,
	}
	if s.ConsumerProvider != nil {
		provider := s.ConsumerProvider
		c.consumerProvider = func(kConfigMap kafka.ConfigMap) (KafkaConsumer, error) {
			configMap := map[string]any{}
			for k, v := range kConfigMap {
				configMap[k] = v
			}
			return provider(configMap)
		}
	}
	if s.ProducerProvider != nil {
		provider := s.ProducerProvider
		c.producerProvider = func(kConfigMap kafka.ConfigMap) (KafkaProducer, error) {
			configMap := map[string]any{}
			for k, v := range kConfigMap {
				configMap[k] = v
			}
			return provider(configMap)
		}
	}
	return c
}

// Reader gets a kafka consumer from the provided config, either from cache or from a new instance
func (c *Client) Reader(_ context.Context, topicConfig ConsumerTopicConfig, opts ...ReaderOption) (Reader, error) {
	err := getDefaultConsumerTopicConfig(&topicConfig)
	if err != nil {
		return nil, err
	}
	c.mu.RLock()
	r, exist := c.readers[topicConfig.ClientID]
	if exist && !r.isClosed {
		c.mu.RUnlock()
		return r, nil
	}
	c.mu.RUnlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	r, exist = c.readers[topicConfig.ClientID]
	if exist && !r.isClosed {
		return r, nil
	}
	reader, err := newReader(readerArgs{
		cfg:              c.conf,
		cCfg:             topicConfig,
		consumerProvider: c.consumerProvider,
		marshaler:        topicConfig.Marshaler,
		l:                c.logger,
		prefix:           c.groupPrefix,
		hooks:            c.lifecycle,
		opts:             opts,
	})
	if err != nil {
		return nil, err
	}
	c.readers[topicConfig.ClientID] = reader
	return c.readers[topicConfig.ClientID], nil
}

// Writer gets a kafka producer from the provided config, either from cache or from a new instance
func (c *Client) Writer(_ context.Context, topicConfig ProducerTopicConfig, opts ...WriterOption) (Writer, error) {
	err := getDefaultProducerTopicConfig(&topicConfig)
	if err != nil {
		return nil, err
	}
	writerKey := getWriterKey(topicConfig)
	c.mu.RLock()
	w, exist := c.writers[writerKey]
	if exist && !w.isClosed {
		c.mu.RUnlock()
		return w, nil
	}
	c.mu.RUnlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	w, exist = c.writers[writerKey]
	if exist && !w.isClosed {
		return w, nil
	}
	writer, err := newWriter(writerArgs{
		cfg:              c.conf,
		pCfg:             topicConfig,
		producerProvider: c.producerProvider,
		marshaler:        topicConfig.Marshaler,
		l:                c.logger,
		t:                getTracer(c.tp),
		p:                c.p,
		hooks:            c.lifecycle,
		opts:             opts,
	})
	if err != nil {
		return nil, err
	}

	c.writers[writerKey] = writer
	return c.writers[writerKey], nil
}

// Close terminates all cached readers and writers gracefully.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.logger != nil {
		c.logger.Debugw(context.Background(), "Close writers and readers")
	}

	var err error
	for _, w := range c.writers {
		w.Close()
	}
	for _, r := range c.readers {
		if e := r.Close(); e != nil {
			err = e
		}
	}
	return err
}

func getTracer(tp trace.TracerProvider) trace.Tracer {
	if tp == nil {
		return nil
	}
	return tp.Tracer(instrumentationName)
}

func getWriterKey(cfg ProducerTopicConfig) string {
	return cfg.ClientID + "-" + cfg.Topic
}

var _ ClientProvider = (*FakeClient)(nil)

// FakeClient is a convenience ClientProvider for testing.
// It allows the specification of your own Reader/Writer while implementing the `ClientProvider` interface,
// which makes it compatible with a work factory.
type FakeClient struct {
	R Reader
	W Writer
}

func (f FakeClient) Reader(_ context.Context, _ ConsumerTopicConfig, _ ...ReaderOption) (Reader, error) {
	return f.R, nil
}

func (f FakeClient) Writer(_ context.Context, _ ProducerTopicConfig, _ ...WriterOption) (Writer, error) {
	return f.W, nil
}

func (f FakeClient) Close() error {
	return nil
}
