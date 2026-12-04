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
// Most formatters don't need the topic and implement Codec instead; adapt one with FromCodec, or set the
// per-direction Marshal / Unmarshal callbacks on ProducerTopicConfig / ConsumerTopicConfig directly.
type Marshaler interface {
	Marshal(req MarshalRequest) ([]byte, error)
	Unmarshal(req UnmarshalRequest) error
}

// Codec is a topic-agnostic encoder. Every zfmt formatter (github.com/zillow/zfmt/zfmtjson, zfmtproto,
// zfmtavro, zfmtbytes) satisfies it, as does any type with these two methods.
type Codec interface {
	Marshal(v any) ([]byte, error)
	Unmarshal(b []byte, v any) error
}

// FromCodec adapts c to a Marshaler that ignores the topic. It returns nil when c is nil.
func FromCodec(c Codec) Marshaler {
	if c == nil {
		return nil
	}
	return codecMarshaler{codec: c}
}

type codecMarshaler struct {
	codec Codec
}

func (m codecMarshaler) Marshal(req MarshalRequest) ([]byte, error) {
	return m.codec.Marshal(req.Value)
}

func (m codecMarshaler) Unmarshal(req UnmarshalRequest) error {
	return m.codec.Unmarshal(req.Data, req.Target)
}

// JSONCodec is a Codec backed by encoding/json. FromCodec(JSONCodec{}) is the marshaler readers and writers
// use when their topic config doesn't set one.
type JSONCodec struct{}

// Marshal encodes v as JSON.
func (JSONCodec) Marshal(v any) ([]byte, error) {
	return json.Marshal(v)
}

// Unmarshal decodes JSON b into v.
func (JSONCodec) Unmarshal(b []byte, v any) error {
	return json.Unmarshal(b, v)
}

var (
	_ Marshaler = codecMarshaler{}
	_ Marshaler = callbackMarshaler{}
	_ Codec     = JSONCodec{}
)

// defaultMarshaler is the marshaler used when a topic config or message has none.
func defaultMarshaler() Marshaler {
	return FromCodec(JSONCodec{})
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
