package zkafkasr

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zillow/zkafka/v3"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func newTestProtoMarshaler(t *testing.T) zkafka.Marshaler {
	t.Helper()
	m, cleanup, err := NewProtoMarshaler(Config{Client: mockClient(t), Serialization: SerializationConfig{AutoRegisterSchemas: true}})
	require.NoError(t, err)
	t.Cleanup(cleanup)
	return m
}

func TestProtoMarshaler_RoundTrip(t *testing.T) {
	// arrange
	m := newTestProtoMarshaler(t)
	in := wrapperspb.String("hello")

	// act
	payload, err := m.Marshal(zkafka.MarshalRequest{Topic: "topic", Value: in})
	require.NoError(t, err)
	out := &wrapperspb.StringValue{}
	err = m.Unmarshal(zkafka.UnmarshalRequest{Topic: "topic", Data: payload, Target: out})

	// assert
	require.NoError(t, err)
	require.Equal(t, byte(0), payload[0], "magic byte")
	require.Equal(t, in.GetValue(), out.GetValue())
}

func TestProtoMarshaler_Errors(t *testing.T) {
	// arrange
	m := newTestProtoMarshaler(t)

	// act
	payload, marshalErr := m.Marshal(zkafka.MarshalRequest{Topic: "topic", Value: "not a proto message"})
	unmarshalErr := m.Unmarshal(zkafka.UnmarshalRequest{Topic: "topic", Data: []byte{0, 0, 0, 0, 99, 1}, Target: &wrapperspb.StringValue{}})

	// assert
	require.Nil(t, payload)
	require.ErrorContains(t, marshalErr, "zkafkasr: serialize protobuf for topic topic")
	require.ErrorContains(t, unmarshalErr, "zkafkasr: deserialize protobuf for topic topic")
}
