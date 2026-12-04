// Package zkafkasr provides zkafka marshalers that encode message values with Confluent Schema Registry
// (avro, protobuf and JSON schema), prefixing each payload with the Confluent wire format header.
//
// It is a separate Go module so that zkafka users who don't use schema registry don't pull the avro,
// protobuf and JSON schema serdes into their module graph.
package zkafkasr

import (
	"errors"
	"fmt"
	"sync"

	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde"
)

// headerLen is the length of the Confluent wire format header: a 0 magic byte and a 4 byte schema ID.
const headerLen = 5

// urlClients caches one schemaregistry.Client per URL, initialized once via sync.OnceValues.
var (
	urlClientsMu sync.Mutex
	urlClients   = make(map[string]*urlClientEntry)
)

type urlClientEntry struct {
	init func() (schemaregistry.Client, error)
}

// Config configures a schema registry marshaler.
type Config struct {
	// URL is the schema registry URL. It is ignored when Client is set. When Client is nil, marshalers
	// constructed with the same URL share one cached client and its schema/ID caches.
	URL string
	// Client is an optional schema registry client. Set it to supply a pre-configured client (or an isolated
	// mock client in tests). When nil, a shared client for URL is used.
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

// client returns cfg.Client, or a shared client cached per cfg.URL when Client is nil.
func (c Config) client() (schemaregistry.Client, error) {
	if c.Client != nil {
		return c.Client, nil
	}
	if c.URL == "" {
		return nil, errors.New("zkafkasr: no schema registry URL or Client provided")
	}
	return clientForURL(c.URL)
}

func clientForURL(url string) (schemaregistry.Client, error) {
	urlClientsMu.Lock()
	entry, ok := urlClients[url]
	if !ok {
		entry = &urlClientEntry{
			init: sync.OnceValues(func() (schemaregistry.Client, error) {
				cl, err := schemaregistry.NewClient(schemaregistry.NewConfig(url))
				if err != nil {
					return nil, fmt.Errorf("zkafkasr: create schema registry client: %w", err)
				}
				return cl, nil
			}),
		}
		urlClients[url] = entry
	}
	urlClientsMu.Unlock()

	cl, err := entry.init()
	if err != nil {
		urlClientsMu.Lock()
		if urlClients[url] == entry {
			delete(urlClients, url)
		}
		urlClientsMu.Unlock()
		return nil, err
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
