package test

import (
	"encoding/json/v2"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zillow/zkafka/v3"
	"github.com/zillow/zkafka/zkafkasr"
)

type jsonFormatter struct{}

func (jsonFormatter) Marshal(v any) ([]byte, error)     { return json.Marshal(v) }
func (jsonFormatter) Unmarshal(b []byte, v any) error   { return json.Unmarshal(b, v) }

// newAvroMarshaler builds a schema registry avro marshaler, failing the test if the config is rejected.
func newAvroMarshaler(t testing.TB, cfg zkafkasr.Config) zkafka.Marshaler {
	t.Helper()
	m, cleanup, err := zkafkasr.NewAvroMarshaler(cfg)
	require.NoError(t, err)
	t.Cleanup(cleanup)
	return m
}

// newProtoMarshaler builds a schema registry protobuf marshaler, failing the test if the config is rejected.
func newProtoMarshaler(t testing.TB, cfg zkafkasr.Config) zkafka.Marshaler {
	t.Helper()
	m, cleanup, err := zkafkasr.NewProtoMarshaler(cfg)
	require.NoError(t, err)
	t.Cleanup(cleanup)
	return m
}

// newJSONMarshaler builds a schema registry JSON schema marshaler, failing the test if the config is rejected.
func newJSONMarshaler(t testing.TB, cfg zkafkasr.Config) zkafka.Marshaler {
	t.Helper()
	m, cleanup, err := zkafkasr.NewJSONMarshaler(cfg)
	require.NoError(t, err)
	t.Cleanup(cleanup)
	return m
}
