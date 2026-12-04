package zkafka

import (
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// WorkFactorySettings holds the configuration applied when constructing a WorkFactory.
type WorkFactorySettings struct {
	Logger            Logger
	TracerProvider    trace.TracerProvider
	TextMapPropagator propagation.TextMapPropagator
	LifecycleHooks    LifecycleHooks
}

// WorkFactoryOption configures a WorkFactory.
type WorkFactoryOption func(*WorkFactorySettings)

// WithLogger provides an option to override the logger to use. Default is noop.
func WithLogger(l Logger) WorkFactoryOption {
	return func(s *WorkFactorySettings) {
		if l != nil {
			s.Logger = l
		}
	}
}

// WithTracerProvider provides an option to specify the otel tracer provider used by created Work objects.
// Defaults to nil (which means no tracing).
func WithTracerProvider(tp trace.TracerProvider) WorkFactoryOption {
	return func(s *WorkFactorySettings) {
		if tp != nil {
			s.TracerProvider = tp
		}
	}
}

// WithTextMapPropagator provides an option to specify the otel text map propagator used by created Work objects.
// Defaults to nil (which means no propagation across transports).
func WithTextMapPropagator(p propagation.TextMapPropagator) WorkFactoryOption {
	return func(s *WorkFactorySettings) {
		s.TextMapPropagator = p
	}
}
