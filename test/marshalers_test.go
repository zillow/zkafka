package test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zillow/zkafka/v3"
	"github.com/zillow/zkafka/v3/zkafkasr"
)

// newAvroMarshaler builds a schema registry avro marshaler, failing the test if the config is rejected.
func newAvroMarshaler(t testing.TB, cfg zkafkasr.Config) zkafka.Marshaler {
	t.Helper()
	m, err := zkafkasr.NewAvroMarshaler(cfg)
	require.NoError(t, err)
	return m
}

// newProtoMarshaler builds a schema registry protobuf marshaler, failing the test if the config is rejected.
func newProtoMarshaler(t testing.TB, cfg zkafkasr.Config) zkafka.Marshaler {
	t.Helper()
	m, err := zkafkasr.NewProtoMarshaler(cfg)
	require.NoError(t, err)
	return m
}

// newJSONMarshaler builds a schema registry JSON schema marshaler, failing the test if the config is rejected.
func newJSONMarshaler(t testing.TB, cfg zkafkasr.Config) zkafka.Marshaler {
	t.Helper()
	m, err := zkafkasr.NewJSONMarshaler(cfg)
	require.NoError(t, err)
	return m
}
