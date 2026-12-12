package zkafkasr

import (
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"
	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry/serde"
	"github.com/stretchr/testify/require"
)

func TestConfig_subjectNameStrategy(t *testing.T) {
	tests := []struct {
		name string
		cfg  Config
		want string
	}{
		{name: "configured subject name", cfg: Config{SubjectName: "custom-subject"}, want: "custom-subject"},
		{name: "topic name strategy by default", cfg: Config{}, want: "topic-value"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// arrange
			strategy := tt.cfg.subjectNameStrategy()

			// act
			got, err := strategy("topic", serde.ValueSerde, schemaregistry.SchemaInfo{})

			// assert
			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestConfig_client_UsesProvidedClient(t *testing.T) {
	// arrange
	cl := mockClient(t)

	// act
	got, err := Config{Client: cl, URL: "ignored"}.client()

	// assert
	require.NoError(t, err)
	require.Same(t, cl, got)
}

func TestConfig_client_CreatesClientForURL(t *testing.T) {
	// arrange
	cfg := Config{URL: "mock://" + t.Name()}

	// act
	got, err := cfg.client()

	// assert
	require.NoError(t, err)
	require.NotNil(t, got)
}

func TestConfig_client_SharesOneClientPerURL(t *testing.T) {
	// arrange
	cfg := Config{URL: "mock://" + t.Name()}

	// act
	first, err1 := cfg.client()
	second, err2 := cfg.client()

	// assert
	require.NoError(t, err1)
	require.NoError(t, err2)
	require.Same(t, first, second)
}

func TestConfig_client_RequiresURLOrClient(t *testing.T) {
	// arrange
	cfg := Config{}

	// act
	got, err := cfg.client()

	// assert
	require.Nil(t, got)
	require.ErrorContains(t, err, "zkafkasr: no schema registry URL or Client provided")
}

func TestConstructors_RequireURLOrClient(t *testing.T) {
	tests := []struct {
		name string
		ctor func(Config) (any, func(), error)
		cfg  Config
	}{
		{name: "avro", ctor: func(c Config) (any, func(), error) { return NewAvroMarshaler(c) }, cfg: Config{Serialization: SerializationConfig{Schema: testAvroSchemaV1}}},
		{name: "protobuf", ctor: func(c Config) (any, func(), error) { return NewProtoMarshaler(c) }},
		{name: "JSON schema", ctor: func(c Config) (any, func(), error) { return NewJSONMarshaler(c) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// arrange
			cfg := tt.cfg

			// act
			m, cleanup, err := tt.ctor(cfg)

			// assert
			require.Nil(t, m)
			require.Nil(t, cleanup)
			require.ErrorContains(t, err, "no schema registry URL or Client provided")
		})
	}
}
