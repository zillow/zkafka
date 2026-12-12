package zkafkasr

import (
	"fmt"

	"github.com/zillow/zkafka/v3"
)

// serdeMarshaler adapts a confluent serializer and deserializer pair that derive the schema from the Go type,
// as the protobuf and JSON schema serdes do.
type serdeMarshaler struct {
	// format names the encoding in errors, for example "protobuf".
	format string
	ser    interface {
		Serialize(topic string, msg any) ([]byte, error)
	}
	deser interface {
		DeserializeInto(topic string, payload []byte, msg any) error
	}
}

var _ zkafka.Marshaler = serdeMarshaler{}

// Marshal serializes req.Value with its registered schema ID.
func (m serdeMarshaler) Marshal(req zkafka.MarshalRequest) ([]byte, error) {
	b, err := m.ser.Serialize(req.Topic, req.Value)
	if err != nil {
		return nil, fmt.Errorf("zkafkasr: serialize %s for topic %s: %w", m.format, req.Topic, err)
	}
	return b, nil
}

// Unmarshal deserializes req.Data into req.Target.
func (m serdeMarshaler) Unmarshal(req zkafka.UnmarshalRequest) error {
	if err := m.deser.DeserializeInto(req.Topic, req.Data, req.Target); err != nil {
		return fmt.Errorf("zkafkasr: deserialize %s for topic %s: %w", m.format, req.Topic, err)
	}
	return nil
}
