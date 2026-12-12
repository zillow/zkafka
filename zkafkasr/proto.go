package zkafkasr

import (
	"fmt"

	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde/protobuf"
	"github.com/zillow/zkafka/v3"
)

// NewProtoMarshaler returns a zkafka.Marshaler for generated protobuf messages. The schema comes from the
// message type, so cfg.Serialization.Schema and cfg.Deserialization.Schema are ignored.
//
// Call cleanup at teardown to close the serializer and deserializer. It leaves the schema registry client open.
func NewProtoMarshaler(cfg Config) (zkafka.Marshaler, func(), error) {
	cl, err := cfg.client()
	if err != nil {
		return nil, nil, err
	}
	deser, err := protobuf.NewDeserializer(cl, serde.ValueSerde, protobuf.NewDeserializerConfig())
	if err != nil {
		return nil, nil, fmt.Errorf("zkafkasr: create protobuf deserializer: %w", err)
	}
	deser.SubjectNameStrategy = cfg.subjectNameStrategy()
	serConfig := protobuf.NewSerializerConfig()
	serConfig.AutoRegisterSchemas = cfg.Serialization.AutoRegisterSchemas
	serConfig.NormalizeSchemas = true
	ser, err := protobuf.NewSerializer(cl, serde.ValueSerde, serConfig)
	if err != nil {
		closeAll(deser)()
		return nil, nil, fmt.Errorf("zkafkasr: create protobuf serializer: %w", err)
	}
	ser.SubjectNameStrategy = cfg.subjectNameStrategy()
	return serdeMarshaler{format: "protobuf", ser: ser, deser: deser}, closeAll(ser, deser), nil
}
