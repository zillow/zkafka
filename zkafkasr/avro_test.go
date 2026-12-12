package zkafkasr

import (
	"encoding/binary"
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"
	"github.com/stretchr/testify/require"
	"github.com/zillow/zkafka/v3"
)

// newTestAvroMarshaler builds an avro marshaler on a mock registry private to the test.
func newTestAvroMarshaler(t *testing.T, writer, reader string, autoRegister bool) *avroMarshaler {
	t.Helper()
	m, cleanup, err := NewAvroMarshaler(Config{
		Client:          mockClient(t),
		Serialization:   SerializationConfig{AutoRegisterSchemas: autoRegister, Schema: writer},
		Deserialization: DeserializationConfig{Schema: reader},
	})
	require.NoError(t, err)
	t.Cleanup(cleanup)
	am, ok := m.(*avroMarshaler)
	require.True(t, ok)
	return am
}

func TestNewAvroMarshaler_RejectsInvalidConfig(t *testing.T) {
	tests := []struct {
		name    string
		cfg     Config
		wantErr string
	}{
		{name: "no schema at all", cfg: Config{URL: "mock://x"}, wantErr: "requires Serialization.Schema, Deserialization.Schema or both"},
		{name: "invalid serialization schema", cfg: Config{URL: "mock://x", Serialization: SerializationConfig{Schema: `{"type":"record"`}}, wantErr: "zkafkasr: parse Serialization.Schema"},
		{name: "invalid deserialization schema", cfg: Config{URL: "mock://x", Deserialization: DeserializationConfig{Schema: `{"type":"record"`}}, wantErr: "zkafkasr: parse Deserialization.Schema"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// arrange
			cfg := tt.cfg

			// act
			m, cleanup, err := NewAvroMarshaler(cfg)

			// assert
			require.Nil(t, m)
			require.Nil(t, cleanup)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestAvroMarshaler_RoundTrip_ResolvesEvolvedSchema(t *testing.T) {
	// arrange
	m := newTestAvroMarshaler(t, testAvroSchemaV1, testAvroSchemaV2, true)
	in := testAvroEventV1{ID: "abc", Count: 9}

	// act
	payload, err := m.Marshal(zkafka.MarshalRequest{Topic: "topic", Value: in})
	require.NoError(t, err)
	var out testAvroEventV2
	err = m.Unmarshal(zkafka.UnmarshalRequest{Topic: "topic", Data: payload, Target: &out})

	// assert
	require.NoError(t, err)
	require.Equal(t, testAvroEventV2{ID: "abc", Count: 9, Note: "n/a"}, out)
}

func TestAvroMarshaler_Marshal_WritesConfluentWireFormat(t *testing.T) {
	// arrange
	m := newTestAvroMarshaler(t, testAvroSchemaV1, "", true)

	// act
	payload, err := m.Marshal(zkafka.MarshalRequest{Topic: "topic", Value: testAvroEventV1{ID: "abc", Count: 1}})

	// assert
	require.NoError(t, err)
	require.Greater(t, len(payload), headerLen)
	require.Equal(t, byte(0), payload[0], "magic byte")
	require.NotZero(t, binary.BigEndian.Uint32(payload[1:headerLen]), "schema id")
}

func TestAvroMarshaler_Marshal_CachesSchemaIDPerTopic(t *testing.T) {
	// arrange
	m := newTestAvroMarshaler(t, testAvroSchemaV1, "", true)

	// act
	first, err1 := m.Marshal(zkafka.MarshalRequest{Topic: "topic", Value: testAvroEventV1{ID: "a"}})
	_, cached := m.ids.Load("topic")
	second, err2 := m.Marshal(zkafka.MarshalRequest{Topic: "topic", Value: testAvroEventV1{ID: "a"}})

	// assert
	require.NoError(t, err1)
	require.NoError(t, err2)
	require.True(t, cached, "schema id should be cached for the topic after the first write")
	require.Equal(t, first, second)
}

func TestAvroMarshaler_Unmarshal_CachesResolvedSchemaBySchemaID(t *testing.T) {
	// arrange
	m := newTestAvroMarshaler(t, testAvroSchemaV1, testAvroSchemaV2, true)
	payload, err := m.Marshal(zkafka.MarshalRequest{Topic: "topic", Value: testAvroEventV1{ID: "abc", Count: 9}})
	require.NoError(t, err)
	schemaID := binary.BigEndian.Uint32(payload[1:headerLen])

	// act
	var first, second testAvroEventV2
	err1 := m.Unmarshal(zkafka.UnmarshalRequest{Topic: "topic", Data: payload, Target: &first})
	_, cached := m.resolved.Load(schemaID)
	err2 := m.Unmarshal(zkafka.UnmarshalRequest{Topic: "topic", Data: payload, Target: &second})

	// assert
	require.NoError(t, err1)
	require.NoError(t, err2)
	require.True(t, cached, "resolved schema should be cached by schema id after the first read")
	require.Equal(t, first, second)
}

func TestAvroMarshaler_SharedClientAcrossWriterAndReader(t *testing.T) {
	// arrange
	cl := mockClient(t)
	writer, writerCleanup, err := NewAvroMarshaler(Config{Client: cl, Serialization: SerializationConfig{AutoRegisterSchemas: true, Schema: testAvroSchemaV1}})
	require.NoError(t, err)
	t.Cleanup(writerCleanup)
	reader, readerCleanup, err := NewAvroMarshaler(Config{Client: cl, Deserialization: DeserializationConfig{Schema: testAvroSchemaV1}})
	require.NoError(t, err)
	t.Cleanup(readerCleanup)
	payload, err := writer.Marshal(zkafka.MarshalRequest{Topic: "topic", Value: testAvroEventV1{ID: "shared", Count: 2}})
	require.NoError(t, err)

	// act
	var out testAvroEventV1
	err = reader.Unmarshal(zkafka.UnmarshalRequest{Topic: "topic", Data: payload, Target: &out})

	// assert
	require.NoError(t, err)
	require.Equal(t, testAvroEventV1{ID: "shared", Count: 2}, out)
}

// closeRecordingClient records Close, which the mock registry client otherwise ignores.
type closeRecordingClient struct {
	schemaregistry.Client
	closed bool
}

func (c *closeRecordingClient) Close() error {
	c.closed = true
	return c.Client.Close()
}

func TestCleanup_LeavesTheSchemaRegistryClientOpen(t *testing.T) {
	// arrange
	cl := &closeRecordingClient{Client: mockClient(t)}
	writer, writerCleanup, err := NewAvroMarshaler(Config{Client: cl, Serialization: SerializationConfig{AutoRegisterSchemas: true, Schema: testAvroSchemaV1}})
	require.NoError(t, err)
	_, protoCleanup, err := NewProtoMarshaler(Config{Client: cl})
	require.NoError(t, err)
	_, jsonCleanup, err := NewJSONMarshaler(Config{Client: cl})
	require.NoError(t, err)
	payload, err := writer.Marshal(zkafka.MarshalRequest{Topic: "topic", Value: testAvroEventV1{ID: "shared", Count: 2}})
	require.NoError(t, err)

	// act: each cleanup runs twice, which must be safe
	for _, cleanup := range []func(){writerCleanup, protoCleanup, jsonCleanup, writerCleanup, protoCleanup, jsonCleanup} {
		cleanup()
	}

	// assert
	require.False(t, cl.closed, "cleanup closed a client the marshaler doesn't own")
	reader, readerCleanup, err := NewAvroMarshaler(Config{Client: cl, Deserialization: DeserializationConfig{Schema: testAvroSchemaV1}})
	require.NoError(t, err)
	t.Cleanup(readerCleanup)
	var out testAvroEventV1
	require.NoError(t, reader.Unmarshal(zkafka.UnmarshalRequest{Topic: "topic", Data: payload, Target: &out}))
	require.Equal(t, testAvroEventV1{ID: "shared", Count: 2}, out)
}

func TestAvroMarshaler_Marshal_Errors(t *testing.T) {
	tests := []struct {
		name         string
		writer       string
		autoRegister bool
		value        any
		wantErr      string
	}{
		{name: "no serialization schema", writer: "", value: testAvroEventV1{}, wantErr: "zkafkasr: avro marshaler has no Serialization.Schema to write with"},
		{name: "schema not registered and auto register off", writer: testAvroSchemaV1, value: testAvroEventV1{ID: "abc"}, wantErr: "zkafkasr: get avro schema id for topic topic"},
		{name: "value does not match schema", writer: testAvroSchemaV1, autoRegister: true, value: "not a record", wantErr: "zkafkasr: encode avro for topic topic"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// arrange
			m := newTestAvroMarshaler(t, tt.writer, testAvroSchemaV1, tt.autoRegister)

			// act
			payload, err := m.Marshal(zkafka.MarshalRequest{Topic: "topic", Value: tt.value})

			// assert
			require.Nil(t, payload)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestAvroMarshaler_Unmarshal_Errors(t *testing.T) {
	writerOnly := func(t *testing.T) *avroMarshaler { return newTestAvroMarshaler(t, testAvroSchemaV1, "", true) }
	tests := []struct {
		name    string
		reader  string
		payload func(t *testing.T) []byte
		wantErr string
	}{
		{
			name:    "no deserialization schema",
			reader:  "",
			payload: func(t *testing.T) []byte { return []byte{0, 0, 0, 0, 1, 2} },
			wantErr: "zkafkasr: avro marshaler has no Deserialization.Schema to read into",
		},
		{
			name:    "payload shorter than the header",
			reader:  testAvroSchemaV1,
			payload: func(t *testing.T) []byte { return []byte{0, 1} },
			wantErr: "zkafkasr: payload of 2 bytes is shorter than the 5 byte schema registry header",
		},
		{
			name:    "non-zero magic byte",
			reader:  testAvroSchemaV1,
			payload: func(t *testing.T) []byte { return []byte(`{"id":"abc"}`) },
			wantErr: "zkafkasr: not a schema registry payload (magic byte 0x7b)",
		},
		{
			name:    "unknown schema id",
			reader:  testAvroSchemaV1,
			payload: func(t *testing.T) []byte { return []byte{0, 0, 0, 0, 99, 1, 2, 3} },
			wantErr: "zkafkasr: get writer schema 99 for topic topic",
		},
		{
			name:   "incompatible schemas",
			reader: testAvroSchemaIncompatible,
			payload: func(t *testing.T) []byte {
				return marshalWith(t, writerOnly(t), testAvroEventV1{ID: "abc"})
			},
			wantErr: "against Deserialization.Schema",
		},
		{
			name:   "corrupt body",
			reader: testAvroSchemaV1,
			payload: func(t *testing.T) []byte {
				return marshalWith(t, writerOnly(t), testAvroEventV1{ID: "a long enough id", Count: 1})[:6]
			},
			wantErr: "zkafkasr: decode avro for topic topic",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// arrange
			m := newTestAvroMarshaler(t, testAvroSchemaV1, tt.reader, true)
			// the writer in a case shares the per-test mock registry, so register through this marshaler first
			_, err := m.Marshal(zkafka.MarshalRequest{Topic: "topic", Value: testAvroEventV1{ID: "seed"}})
			require.NoError(t, err)
			data := tt.payload(t)

			// act
			var out testAvroEventV1
			err = m.Unmarshal(zkafka.UnmarshalRequest{Topic: "topic", Data: data, Target: &out})

			// assert
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func marshalWith(t *testing.T, m *avroMarshaler, v any) []byte {
	t.Helper()
	b, err := m.Marshal(zkafka.MarshalRequest{Topic: "topic", Value: v})
	require.NoError(t, err)
	return b
}
