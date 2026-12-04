package zkafka

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/otel/propagation"
)

// DeadLetterSettings configures dead-letter topic forwarding on a Work instance.
type DeadLetterSettings struct {
	Topic ProducerTopicConfig
}

// WorkSettings holds the configuration applied when creating a Work instance.
type WorkSettings struct {
	// Speedup increases the concurrencyFactor (virtual partition pool size) for a worker.
	Speedup uint16
	// CircuitBreakAfter is the number of consecutive failures before opening the circuit.
	CircuitBreakAfter uint32
	// CircuitBreakFor is the duration for which to keep the circuit open once broken.
	CircuitBreakFor time.Duration
	// DisableCircuitBreaker disables the circuit breaker so that it never breaks.
	DisableCircuitBreaker bool
	// DisableBusyLoopBreaker disables the busy loop breaker when the circuit is open.
	DisableBusyLoopBreaker bool
	// OnDones are callbacks executed after processing of each kafka message.
	OnDones []func(ctx context.Context, message *Message, err error)
	// LifecycleHooks overrides the WorkFactory's default lifecycle hooks for this Work.
	LifecycleHooks LifecycleHooks
	// TextMapPropagator overrides the WorkFactory's default text map propagator for this Work.
	TextMapPropagator propagation.TextMapPropagator
	// DeadLetter configures dead-letter topic forwarding. When ConsumerTopicConfig.DeadLetterTopicConfig
	// is set, WorkFactory.Create seeds DeadLetter.Topic before caller WorkOptions run so options can
	// inspect or extend it.
	DeadLetter *DeadLetterSettings
}

// WorkOption configures a Work instance.
type WorkOption func(*WorkSettings)

// WithSpeedup increases the concurrencyFactor for a worker.
// concurrencyFactor is how many go routines can be running in parallel.
// NOTE: it's strongly recommended to add more worker instances rather than using this option to speed up each worker.
func WithSpeedup(times uint16) WorkOption {
	return func(s *WorkSettings) {
		if times > 0 {
			s.Speedup = times
		}
	}
}

// WithDisableCircuitBreaker allows the user to control whether circuit breaker is disabled or not.
func WithDisableCircuitBreaker(isDisabled bool) WorkOption {
	return func(s *WorkSettings) {
		s.DisableCircuitBreaker = isDisabled
	}
}

// WithOnDone allows you to specify a callback function executed after processing of a kafka message.
func WithOnDone(f func(ctx context.Context, message *Message, err error)) WorkOption {
	return func(s *WorkSettings) {
		if f != nil {
			s.OnDones = append(s.OnDones, f)
		}
	}
}

// WithLifecycleHooks overrides the lifecycle hooks for this Work.
func WithLifecycleHooks(h LifecycleHooks) WorkOption {
	return func(s *WorkSettings) {
		s.LifecycleHooks = h
	}
}

func newDLTOnDone(w *Work, dlt DeadLetterSettings) func(ctx context.Context, message *Message, errProc error) {
	return func(ctx context.Context, message *Message, errProc error) {
		if message == nil {
			return
		}

		// if not specified explicitly in dlt config, use ClientID and username/pw from consumerTopicConfig
		dltConfig := dlt.Topic
		if dltConfig.ClientID == "" {
			dltConfig.ClientID = w.topicConfig.ClientID
		}
		if dltConfig.SaslUsername == nil || *dltConfig.SaslUsername == "" {
			dltConfig.SaslUsername = w.topicConfig.SaslUsername
		}
		if dltConfig.SaslPassword == nil || *dltConfig.SaslPassword == "" {
			dltConfig.SaslPassword = w.topicConfig.SaslPassword
		}
		// even if we're going to skip forwarding a message to the DLT (because there was no error),
		// establish a writer to the DLT early, so when the time comes the write is fast
		writer, err := w.kafkaProvider.Writer(ctx, dltConfig)
		if err != nil {
			w.logger.Errorw(ctx, "Failed to get writer for dlt", "error", err, "offset", message.Offset, "partition", message.Partition, "source_topic", message.Topic, "dlt_topic", dltConfig.Topic)
			return
		}

		// only write to dlt if an error occurred
		if errProc == nil {
			return
		}

		if processError, ok := errors.AsType[ProcessError](errProc); ok && processError.DisableDLTWrite {
			return
		}

		if _, err := writer.WriteRaw(ctx, message.Key, message.Value); err != nil {
			w.logger.Errorw(ctx, "Failed to forward to DLT", "error", err, "offset", message.Offset, "partition", message.Partition, "source_topic", message.Topic, "dlt_topic", dltConfig.Topic)
		}
	}
}
