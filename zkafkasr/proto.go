package zkafkasr

import (
	"fmt"

	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde/protobuf"
	"github.com/zillow/zkafka/v3"
)

// NewProtoMarshaler returns a zkafka.Marshaler for generated protobuf messages. The schema comes from the
// message type, so cfg.Serialization.Schema and cfg.Deserialization.Schema are ignored.
func NewProtoMarshaler(cfg Config) (zkafka.Marshaler, error) {
	cl, err := cfg.client()
	if err != nil {
		return nil, err
	}
	deser, err := protobuf.NewDeserializer(cl, serde.ValueSerde, protobuf.NewDeserializerConfig())
	if err != nil {
		return nil, fmt.Errorf("zkafkasr: create protobuf deserializer: %w", err)
	}
	deser.SubjectNameStrategy = cfg.subjectNameStrategy()
	serConfig := protobuf.NewSerializerConfig()
	serConfig.AutoRegisterSchemas = cfg.Serialization.AutoRegisterSchemas
	serConfig.NormalizeSchemas = true
	ser, err := protobuf.NewSerializer(cl, serde.ValueSerde, serConfig)
	if err != nil {
		return nil, fmt.Errorf("zkafkasr: create protobuf serializer: %w", err)
	}
	ser.SubjectNameStrategy = cfg.subjectNameStrategy()
	return serdeMarshaler{format: "protobuf", ser: ser, deser: deser}, nil
}
