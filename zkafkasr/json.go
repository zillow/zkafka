package zkafkasr

import (
	"fmt"

	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde/jsonschema"
	"github.com/zillow/zkafka/v3"
)

// NewJSONMarshaler returns a zkafka.Marshaler that writes values as JSON with a JSON schema registered in
// schema registry. The schema is derived from the Go type, so cfg.Serialization.Schema and
// cfg.Deserialization.Schema are ignored.
func NewJSONMarshaler(cfg Config) (zkafka.Marshaler, error) {
	cl, err := cfg.client()
	if err != nil {
		return nil, err
	}
	deser, err := jsonschema.NewDeserializer(cl, serde.ValueSerde, jsonschema.NewDeserializerConfig())
	if err != nil {
		return nil, fmt.Errorf("zkafkasr: create JSON schema deserializer: %w", err)
	}
	deser.SubjectNameStrategy = cfg.subjectNameStrategy()
	serConfig := jsonschema.NewSerializerConfig()
	serConfig.AutoRegisterSchemas = cfg.Serialization.AutoRegisterSchemas
	serConfig.NormalizeSchemas = true
	ser, err := jsonschema.NewSerializer(cl, serde.ValueSerde, serConfig)
	if err != nil {
		return nil, fmt.Errorf("zkafkasr: create JSON schema serializer: %w", err)
	}
	ser.SubjectNameStrategy = cfg.subjectNameStrategy()
	return serdeMarshaler{format: "JSON schema", ser: ser, deser: deser}, nil
}
