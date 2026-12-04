package zkafkasr

import (
	"errors"
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"
	"github.com/stretchr/testify/require"
)

const (
	testAvroSchemaV1 = `{"type":"record","name":"TestEvent","namespace":"zkafkasr.test","fields":[{"name":"id","type":"string"},{"name":"count","type":"int"}]}`
	// testAvroSchemaV2 adds a defaulted field, a backward compatible evolution of V1
	testAvroSchemaV2 = `{"type":"record","name":"TestEvent","namespace":"zkafkasr.test","fields":[{"name":"id","type":"string"},{"name":"count","type":"int"},{"name":"note","type":"string","default":"n/a"}]}`
	// testAvroSchemaIncompatible changes the type of id, which cannot be resolved against V1
	testAvroSchemaIncompatible = `{"type":"record","name":"TestEvent","namespace":"zkafkasr.test","fields":[{"name":"id","type":"int"},{"name":"count","type":"int"}]}`
)

type testAvroEventV1 struct {
	ID    string `avro:"id"`
	Count int    `avro:"count"`
}

type testAvroEventV2 struct {
	ID    string `avro:"id"`
	Count int    `avro:"count"`
	Note  string `avro:"note"`
}

type testJSONEvent struct {
	Name string `json:"name"`
	Age  int    `json:"age"`
}

// failingJSONEvent always fails to encode, to drive the serializer's error path
type failingJSONEvent struct{}

func (failingJSONEvent) MarshalJSON() ([]byte, error) {
	return nil, errors.New("boom")
}

// mockClient returns a mock schema registry client private to the test.
func mockClient(t *testing.T) schemaregistry.Client {
	t.Helper()
	cl, err := schemaregistry.NewClient(schemaregistry.NewConfig("mock://" + t.Name()))
	require.NoError(t, err)
	return cl
}
