package zkafka

import (
	"testing"

	"github.com/stretchr/testify/require"
)

type testJSONEvent struct {
	Name string `json:"name"`
	Age  int    `json:"age"`
}

// recordingCodec records the values it was asked to encode and decode.
type recordingCodec struct {
	marshaled   []any
	unmarshaled [][]byte
}

func (c *recordingCodec) Marshal(v any) ([]byte, error) {
	c.marshaled = append(c.marshaled, v)
	return []byte("encoded"), nil
}

func (c *recordingCodec) Unmarshal(b []byte, _ any) error {
	c.unmarshaled = append(c.unmarshaled, b)
	return nil
}

func TestJSONCodec_RoundTrip(t *testing.T) {
	// arrange
	codec := JSONCodec{}
	in := testJSONEvent{Name: "stewy", Age: 7}

	// act
	b, err := codec.Marshal(in)
	require.NoError(t, err)
	var out testJSONEvent
	err = codec.Unmarshal(b, &out)

	// assert
	require.NoError(t, err)
	require.JSONEq(t, `{"name":"stewy","age":7}`, string(b))
	require.Equal(t, in, out)
}

func TestFromCodec_PassesValueAndDataThrough(t *testing.T) {
	// arrange
	codec := &recordingCodec{}
	m := FromCodec(codec)

	// act
	b, err := m.Marshal(MarshalRequest{Topic: "topic", Value: "value"})
	require.NoError(t, err)
	err = m.Unmarshal(UnmarshalRequest{Topic: "topic", Data: []byte("data"), Target: new(string)})

	// assert
	require.NoError(t, err)
	require.Equal(t, []byte("encoded"), b)
	require.Equal(t, []any{"value"}, codec.marshaled)
	require.Equal(t, [][]byte{[]byte("data")}, codec.unmarshaled)
}

func TestFromCodec_NilCodecReturnsNil(t *testing.T) {
	// arrange
	var codec Codec

	// act
	m := FromCodec(codec)

	// assert
	require.Nil(t, m)
}

func TestFromCodec_PropagatesCodecErrors(t *testing.T) {
	// arrange
	m := FromCodec(JSONCodec{})

	// act
	_, marshalErr := m.Marshal(MarshalRequest{Topic: "topic", Value: make(chan int)})
	unmarshalErr := m.Unmarshal(UnmarshalRequest{Topic: "topic", Data: []byte("{"), Target: &testJSONEvent{}})

	// assert
	require.ErrorContains(t, marshalErr, "unsupported type: chan int")
	require.ErrorContains(t, unmarshalErr, "unexpected end of JSON input")
}

func Test_defaultMarshaler_IsJSON(t *testing.T) {
	// arrange
	m := defaultMarshaler()

	// act
	b, err := m.Marshal(MarshalRequest{Topic: "topic", Value: testJSONEvent{Name: "lydia", Age: 3}})

	// assert
	require.NoError(t, err)
	require.JSONEq(t, `{"name":"lydia","age":3}`, string(b))
}

func Test_resolveMarshaler_Precedence(t *testing.T) {
	t.Run("nil marshaler and callbacks default to JSON", func(t *testing.T) {
		m := resolveMarshaler(nil, nil, nil)
		b, err := m.Marshal(MarshalRequest{Topic: "t", Value: testJSONEvent{Name: "a", Age: 1}})
		require.NoError(t, err)
		require.JSONEq(t, `{"name":"a","age":1}`, string(b))

		var out testJSONEvent
		require.NoError(t, m.Unmarshal(UnmarshalRequest{Topic: "t", Data: b, Target: &out}))
		require.Equal(t, testJSONEvent{Name: "a", Age: 1}, out)
	})

	t.Run("marshal callback overrides Marshaler.Marshal while Unmarshal delegates to Marshaler", func(t *testing.T) {
		rec := &recordingCodec{}
		m := resolveMarshaler(
			FromCodec(rec),
			func(v any) ([]byte, error) { return []byte("from-callback"), nil },
			nil,
		)

		b, err := m.Marshal(MarshalRequest{Topic: "t", Value: "x"})
		require.NoError(t, err)
		require.Equal(t, []byte("from-callback"), b)
		require.Empty(t, rec.marshaled)

		require.NoError(t, m.Unmarshal(UnmarshalRequest{Topic: "t", Data: []byte("raw"), Target: new(string)}))
		require.Equal(t, [][]byte{[]byte("raw")}, rec.unmarshaled)
	})

	t.Run("unmarshal callback overrides Marshaler.Unmarshal while Marshal delegates to Marshaler", func(t *testing.T) {
		rec := &recordingCodec{}
		var gotData []byte
		m := resolveMarshaler(
			FromCodec(rec),
			nil,
			func(data []byte, v any) error {
				gotData = append([]byte(nil), data...)
				return nil
			},
		)

		b, err := m.Marshal(MarshalRequest{Topic: "t", Value: "v"})
		require.NoError(t, err)
		require.Equal(t, []byte("encoded"), b)
		require.Equal(t, []any{"v"}, rec.marshaled)

		require.NoError(t, m.Unmarshal(UnmarshalRequest{Topic: "t", Data: []byte("wire"), Target: new(string)}))
		require.Equal(t, []byte("wire"), gotData)
		require.Empty(t, rec.unmarshaled)
	})
}
