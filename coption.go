package zkafka

import (
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// ClientSettings holds the configuration applied when constructing a Client.
type ClientSettings struct {
	Logger            Logger
	TracerProvider    trace.TracerProvider
	TextMapPropagator propagation.TextMapPropagator
	KafkaGroupPrefix  string
	LifecycleHooks    LifecycleHooks
	ConsumerProvider  func(config map[string]any) (KafkaConsumer, error)
	ProducerProvider  func(config map[string]any) (KafkaProducer, error)
}

// ClientOption configures a Client.
type ClientOption func(*ClientSettings)

// WithClientLogger applies logger to the client and to all writers/readers which are created
// after this call.
func WithClientLogger(logger Logger) ClientOption {
	return func(s *ClientSettings) {
		if logger != nil {
			s.Logger = logger
		}
	}
}

// WithClientTracerProvider applies an otel tracer provider to the client and to all writers/readers which are created.
func WithClientTracerProvider(tp trace.TracerProvider) ClientOption {
	return func(s *ClientSettings) {
		if tp != nil {
			s.TracerProvider = tp
		}
	}
}

// WithClientTextMapPropagator applies an otel text map propagator to the client and to all writers/readers which are created.
func WithClientTextMapPropagator(p propagation.TextMapPropagator) ClientOption {
	return func(s *ClientSettings) {
		s.TextMapPropagator = p
	}
}

// WithKafkaGroupPrefix creates a groupPrefix which will be added to all consumer groupID
// strings created by this client.
func WithKafkaGroupPrefix(prefix string) ClientOption {
	return func(s *ClientSettings) {
		s.KafkaGroupPrefix = prefix
	}
}

// WithClientLifecycleHooks sets lifecycle hooks for readers and writers created by this client.
func WithClientLifecycleHooks(h LifecycleHooks) ClientOption {
	return func(s *ClientSettings) {
		s.LifecycleHooks = h
	}
}

// WithConsumerProvider allows for the specification of a factory which is responsible for returning
// a KafkaConsumer given a config map.
func WithConsumerProvider(provider func(config map[string]any) (KafkaConsumer, error)) ClientOption {
	return func(s *ClientSettings) {
		if provider == nil {
			s.ConsumerProvider = func(map[string]any) (KafkaConsumer, error) { return nil, nil }
			return
		}
		s.ConsumerProvider = provider
	}
}

// WithProducerProvider allows for the specification of a factory which is responsible for returning
// a KafkaProducer given a config map.
func WithProducerProvider(provider func(config map[string]any) (KafkaProducer, error)) ClientOption {
	return func(s *ClientSettings) {
		if provider == nil {
			s.ProducerProvider = func(map[string]any) (KafkaProducer, error) { return nil, nil }
			return
		}
		s.ProducerProvider = provider
	}
}
