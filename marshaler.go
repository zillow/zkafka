package zkafka

import "encoding/json"

// MarshalRequest is the input to Marshaler.Marshal.
type MarshalRequest struct {
	// Topic is the kafka topic the value is written to.
	Topic string
	// Value is the Go value to encode as the kafka message value.
	Value any
}

// UnmarshalRequest is the input to Marshaler.Unmarshal.
type UnmarshalRequest struct {
	// Topic is the kafka topic the message was read from.
	Topic string
	// Data is the kafka message value.
	Data []byte
	// Target is the value Data is decoded into, typically a pointer.
	Target any
}

// Marshaler converts between Go values and kafka message values. Readers and writers use it to encode values
// for Write and to decode them for Message.Decode. The requests carry the topic, which schema registry
// marshalers (see module github.com/zillow/zkafka/zkafkasr) need to find the subject.
//
// Most formatters don't need the topic and implement Formatter instead; adapt one with FromFormatter, or set the
// per-direction Marshal / Unmarshal callbacks on ProducerTopicConfig / ConsumerTopicConfig directly.
type Marshaler interface {
	Marshal(req MarshalRequest) ([]byte, error)
	Unmarshal(req UnmarshalRequest) error
}

// Formatter is a topic-agnostic encoder. Every zfmt formatter (github.com/zillow/zfmt/zfmtjson, zfmtproto,
// zfmtavro, zfmtbytes) satisfies it, as does any type with these two methods.
type Formatter interface {
	Marshal(v any) ([]byte, error)
	Unmarshal(b []byte, v any) error
}

// FromFormatter adapts f to a Marshaler that ignores the topic. It returns nil when f is nil.
func FromFormatter(f Formatter) Marshaler {
	if f == nil {
		return nil
	}
	return formatterMarshaler{formatter: f}
}

type formatterMarshaler struct {
	formatter Formatter
}

func (m formatterMarshaler) Marshal(req MarshalRequest) ([]byte, error) {
	return m.formatter.Marshal(req.Value)
}

func (m formatterMarshaler) Unmarshal(req UnmarshalRequest) error {
	return m.formatter.Unmarshal(req.Data, req.Target)
}

// JSONFormatter is a Formatter backed by encoding/json. FromFormatter(JSONFormatter{}) is the marshaler readers
// and writers use when their topic config doesn't set one.
type JSONFormatter struct{}

// Marshal encodes v as JSON.
func (JSONFormatter) Marshal(v any) ([]byte, error) {
	return json.Marshal(v)
}

// Unmarshal decodes JSON b into v.
func (JSONFormatter) Unmarshal(b []byte, v any) error {
	return json.Unmarshal(b, v)
}

var (
	_ Marshaler = formatterMarshaler{}
	_ Marshaler = callbackMarshaler{}
	_ Formatter = JSONFormatter{}
)

// defaultMarshaler is the marshaler used when a topic config or message has none.
func defaultMarshaler() Marshaler {
	return FromFormatter(JSONFormatter{})
}

// resolveMarshaler returns the effective Marshaler for a reader or writer.
// Precedence: per-direction callback > m > defaultMarshaler() (JSON).
func resolveMarshaler(m Marshaler, marshal func(v any) ([]byte, error), unmarshal func(data []byte, v any) error) Marshaler {
	base := m
	if base == nil {
		base = defaultMarshaler()
	}
	if marshal == nil && unmarshal == nil {
		return base
	}
	return callbackMarshaler{
		base:      base,
		marshal:   marshal,
		unmarshal: unmarshal,
	}
}

type callbackMarshaler struct {
	base      Marshaler
	marshal   func(v any) ([]byte, error)
	unmarshal func(data []byte, v any) error
}

func (c callbackMarshaler) Marshal(req MarshalRequest) ([]byte, error) {
	if c.marshal != nil {
		return c.marshal(req.Value)
	}
	return c.base.Marshal(req)
}

func (c callbackMarshaler) Unmarshal(req UnmarshalRequest) error {
	if c.unmarshal != nil {
		return c.unmarshal(req.Data, req.Target)
	}
	return c.base.Unmarshal(req)
}
