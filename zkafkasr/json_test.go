package zkafkasr

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zillow/zkafka/v3"
)

func newTestJSONMarshaler(t *testing.T) zkafka.Marshaler {
	t.Helper()
	m, cleanup, err := NewJSONMarshaler(Config{Client: mockClient(t), Serialization: SerializationConfig{AutoRegisterSchemas: true}})
	require.NoError(t, err)
	t.Cleanup(cleanup)
	return m
}

func TestJSONMarshaler_RoundTrip(t *testing.T) {
	// arrange
	m := newTestJSONMarshaler(t)
	in := testJSONEvent{Name: "asif", Age: 30}

	// act
	payload, err := m.Marshal(zkafka.MarshalRequest{Topic: "topic", Value: in})
	require.NoError(t, err)
	var out testJSONEvent
	err = m.Unmarshal(zkafka.UnmarshalRequest{Topic: "topic", Data: payload, Target: &out})

	// assert
	require.NoError(t, err)
	require.Equal(t, byte(0), payload[0], "magic byte")
	require.Equal(t, in, out)
}

func TestJSONMarshaler_Errors(t *testing.T) {
	// arrange
	m := newTestJSONMarshaler(t)

	// act
	payload, marshalErr := m.Marshal(zkafka.MarshalRequest{Topic: "topic", Value: failingJSONEvent{}})
	var out testJSONEvent
	unmarshalErr := m.Unmarshal(zkafka.UnmarshalRequest{Topic: "topic", Data: []byte{0, 0, 0, 0, 99, 1}, Target: &out})

	// assert
	require.Nil(t, payload)
	require.ErrorContains(t, marshalErr, "zkafkasr: serialize JSON schema for topic topic")
	require.ErrorContains(t, unmarshalErr, "zkafkasr: deserialize JSON schema for topic topic")
}
