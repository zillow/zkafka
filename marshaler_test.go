package zkafka

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type testJSONEvent struct {
	Name string `json:"name"`
	Age  int    `json:"age"`
}

// recordingFormatter records the values it was asked to encode and decode.
type recordingFormatter struct {
	marshaled   []any
	unmarshaled [][]byte
}

func (c *recordingFormatter) Marshal(v any) ([]byte, error) {
	c.marshaled = append(c.marshaled, v)
	return []byte("encoded"), nil
}

func (c *recordingFormatter) Unmarshal(b []byte, _ any) error {
	c.unmarshaled = append(c.unmarshaled, b)
	return nil
}

func TestJSONFormatter_RoundTrip(t *testing.T) {
	// arrange
	formatter := jsonFormatter{}
	in := testJSONEvent{Name: "stewy", Age: 7}

	// act
	b, err := formatter.Marshal(in)
	require.NoError(t, err)
	var out testJSONEvent
	err = formatter.Unmarshal(b, &out)

	// assert
	require.NoError(t, err)
	require.JSONEq(t, `{"name":"stewy","age":7}`, string(b))
	require.Equal(t, in, out)
}

func TestJSONFormatter_V1CompatAndV2Strictness(t *testing.T) {
	formatter := jsonFormatter{}

	t.Run("nil slices and maps marshal as null and keys are sorted", func(t *testing.T) {
		type payload struct {
			Items []string       `json:"items"`
			Meta  map[string]int `json:"meta"`
		}
		b, err := formatter.Marshal(payload{})
		require.NoError(t, err)
		require.Equal(t, `{"items":null,"meta":null}`, string(b))

		m := map[string]int{"z": 1, "a": 2, "m": 3}
		b, err = formatter.Marshal(m)
		require.NoError(t, err)
		require.Equal(t, `{"a":2,"m":3,"z":1}`, string(b))
	})

	t.Run("case-insensitive field matching preserves delimiter", func(t *testing.T) {
		type payload struct {
			FirstName string `json:"first_name"`
		}
		var out payload
		require.NoError(t, formatter.Unmarshal([]byte(`{"FIRST_NAME":"ada"}`), &out))
		require.Equal(t, "ada", out.FirstName)

		var outNoMatch payload
		require.NoError(t, formatter.Unmarshal([]byte(`{"firstname":"ada"}`), &outNoMatch))
		require.Empty(t, outNoMatch.FirstName)
	})

	t.Run("time.Duration encodes and decodes as numeric nanoseconds", func(t *testing.T) {
		type payload struct {
			Delay time.Duration
		}
		in := payload{Delay: time.Second}

		b, err := formatter.Marshal(in)
		require.NoError(t, err)
		require.Equal(t, `{"Delay":1000000000}`, string(b))

		var got payload
		require.NoError(t, formatter.Unmarshal([]byte(`{"Delay":1000000000}`), &got))
		require.Equal(t, in, got)
	})

	t.Run("legacy omitempty omits zero scalars and preserves non-nil pointer to empty string", func(t *testing.T) {
		type payload struct {
			Count   int     `json:"count,omitempty"`
			Enabled bool    `json:"enabled,omitempty"`
			Name    *string `json:",omitempty"`
		}

		b, err := formatter.Marshal(payload{})
		require.NoError(t, err)
		require.Equal(t, `{}`, string(b))

		empty := ""
		b, err = formatter.Marshal(payload{Name: &empty})
		require.NoError(t, err)
		require.Equal(t, `{"Name":""}`, string(b))

		var got payload
		require.NoError(t, formatter.Unmarshal(b, &got))
		require.NotNil(t, got.Name)
		require.Equal(t, "", *got.Name)
	})

	t.Run("byte arrays encode and decode as JSON number arrays and HTML is escaped", func(t *testing.T) {
		type payload struct {
			ID [2]byte
		}
		in := payload{ID: [2]byte{1, 2}}

		b, err := formatter.Marshal(in)
		require.NoError(t, err)
		require.Equal(t, `{"ID":[1,2]}`, string(b))

		var got payload
		require.NoError(t, formatter.Unmarshal([]byte(`{"ID":[1,2]}`), &got))
		require.Equal(t, in, got)

		htmlBytes, err := formatter.Marshal("<a>&b")
		require.NoError(t, err)
		require.Equal(t, `"\u003ca\u003e\u0026b"`, string(htmlBytes))
	})

	t.Run("duplicate object names and invalid UTF-8 fail", func(t *testing.T) {
		var out testJSONEvent
		require.ErrorContains(t, formatter.Unmarshal([]byte(`{"name":"a","name":"b"}`), &out), "duplicate object member name")
		_, err := formatter.Marshal(testJSONEvent{Name: string([]byte{0xff, 0xfe})})
		require.ErrorContains(t, err, "invalid UTF-8")
		require.ErrorContains(t, formatter.Unmarshal([]byte("{\"name\":\"\xff\"}"), &out), "invalid UTF-8")
	})
}

func TestFromFormatter_PassesValueAndDataThrough(t *testing.T) {
	// arrange
	formatter := &recordingFormatter{}
	m := FromFormatter(formatter)

	// act
	b, err := m.Marshal(MarshalRequest{Topic: "topic", Value: "value"})
	require.NoError(t, err)
	err = m.Unmarshal(UnmarshalRequest{Topic: "topic", Data: []byte("data"), Target: new(string)})

	// assert
	require.NoError(t, err)
	require.Equal(t, []byte("encoded"), b)
	require.Equal(t, []any{"value"}, formatter.marshaled)
	require.Equal(t, [][]byte{[]byte("data")}, formatter.unmarshaled)
}

func TestFromFormatter_NilFormatterReturnsNil(t *testing.T) {
	// arrange
	var formatter Formatter

	// act
	m := FromFormatter(formatter)

	// assert
	require.Nil(t, m)
}

func TestFromFormatter_PropagatesFormatterErrors(t *testing.T) {
	// arrange
	m := FromFormatter(jsonFormatter{})

	// act
	_, marshalErr := m.Marshal(MarshalRequest{Topic: "topic", Value: make(chan int)})
	unmarshalErr := m.Unmarshal(UnmarshalRequest{Topic: "topic", Data: []byte("{"), Target: &testJSONEvent{}})

	// assert
	require.ErrorContains(t, marshalErr, "chan int")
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
		rec := &recordingFormatter{}
		m := resolveMarshaler(
			FromFormatter(rec),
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
		rec := &recordingFormatter{}
		var gotData []byte
		m := resolveMarshaler(
			FromFormatter(rec),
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
