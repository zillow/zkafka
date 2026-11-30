// Package zkafkasr provides zkafka marshalers that encode message values with Confluent Schema Registry
// (avro, protobuf and JSON schema), prefixing each payload with the Confluent wire format header.
//
// It is a separate package so that zkafka users who don't use schema registry don't link the avro,
// protobuf and JSON schema serdes it depends on.
package zkafkasr

import (
	"errors"
	"fmt"

	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde"
)

// headerLen is the length of the Confluent wire format header: a 0 magic byte and a 4 byte schema ID.
const headerLen = 5

// Config configures a schema registry marshaler.
type Config struct {
	// URL is the schema registry URL. It is ignored when Client is set.
	URL string
	// Client is an optional schema registry client. Set it to share one client, and its schema and ID
	// caches, across the marshalers of several topics. When nil, the marshaler creates its own client for URL.
	Client schemaregistry.Client
	// Serialization configures how values are written.
	Serialization SerializationConfig
	// Deserialization configures how values are read.
	Deserialization DeserializationConfig
	// SubjectName overrides the subject name. When empty, the topic name strategy is used
	// (https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html#subject-name-strategy).
	SubjectName string
}

// SerializationConfig configures how a schema registry marshaler writes values.
type SerializationConfig struct {
	// AutoRegisterSchemas registers new or evolved schemas with schema registry on write.
	// It is typically left off for production workloads.
	AutoRegisterSchemas bool
	// Schema is the avro schema values are written with. Only the avro marshaler uses it; the protobuf and
	// JSON schema marshalers derive the schema from the Go type.
	Schema string
}

// DeserializationConfig configures how a schema registry marshaler reads values.
type DeserializationConfig struct {
	// Schema is the avro schema values are read into, resolved against the schema each message was written
	// with. Only the avro marshaler uses it; the protobuf and JSON schema marshalers ignore it.
	Schema string
}

// client returns cfg.Client, or a new client for cfg.URL when Client is nil.
func (c Config) client() (schemaregistry.Client, error) {
	if c.Client != nil {
		return c.Client, nil
	}
	if c.URL == "" {
		return nil, errors.New("zkafkasr: no schema registry URL or Client provided")
	}
	cl, err := schemaregistry.NewClient(schemaregistry.NewConfig(c.URL))
	if err != nil {
		return nil, fmt.Errorf("zkafkasr: create schema registry client: %w", err)
	}
	return cl, nil
}

// subjectNameStrategy returns SubjectName when set, and the topic name strategy otherwise.
func (c Config) subjectNameStrategy() serde.SubjectNameStrategyFunc {
	return func(topic string, serdeType serde.Type, schema schemaregistry.SchemaInfo) (string, error) {
		if c.SubjectName != "" {
			return c.SubjectName, nil
		}
		return serde.TopicNameStrategy(topic, serdeType, schema)
	}
}
