package zkafka

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/stretchr/testify/require"
)

func Test_getDefaultConsumerTopicConfig(t *testing.T) {
	type args struct {
		conf *ConsumerTopicConfig
	}
	tests := []struct {
		name           string
		args           args
		wantErr        bool
		expectedTopics []string
	}{
		{
			name: "missing required field (GroupID) => error",
			args: args{conf: &ConsumerTopicConfig{
				Topic:    "test_topic",
				ClientID: "test",
			}},
			wantErr: true,
		},
		{
			name: "missing required field (topic) => error",
			args: args{conf: &ConsumerTopicConfig{
				GroupID:  "test_group",
				ClientID: "test",
			}},
			wantErr: true,
		},
		{
			name: "missing required non empty fields (topic and or Topics) => error",
			args: args{conf: &ConsumerTopicConfig{
				GroupID:  "test_group",
				ClientID: "test",
				Topics:   []string{"", "", ""},
			}},
			wantErr: true,
		},
		{
			name: "missing required field (ClientID) => error",
			args: args{conf: &ConsumerTopicConfig{
				GroupID: "test_group",
				Topic:   "test_topic",
			}},
			wantErr: true,
		},
		{
			name: "has minimum required fields => no error",
			args: args{conf: &ConsumerTopicConfig{
				ClientID: "test",
				GroupID:  "test_group",
				Topic:    "test_topic",
			}},
			wantErr:        false,
			expectedTopics: []string{"test_topic"},
		},
		{
			name: "has minimum required fields (with multitopic subscription) => no error",
			args: args{conf: &ConsumerTopicConfig{
				ClientID: "test",
				GroupID:  "test_group",
				Topic:    "hello",
				Topics:   []string{"test_topic", "tt"},
			}},
			wantErr:        false,
			expectedTopics: []string{"hello", "test_topic", "tt"},
		},
		{
			name: "has minimum required fields (with a 0 process timeout) => no error",
			args: args{conf: &ConsumerTopicConfig{
				ClientID:          "test",
				GroupID:           "test_group",
				Topic:             "test_topic",
				ReadTimeoutMillis: new(0),
			}},
			wantErr:        false,
			expectedTopics: []string{"test_topic"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer recoverThenFail(t)
			err := getDefaultConsumerTopicConfig(tt.args.conf)
			if tt.wantErr {
				require.Error(t, err)
				return
			} else {
				require.NoError(t, err)
			}
			var defaultReadTimeoutMillis = 1000
			var defaultProcessTimeoutMillis = 60000
			var defaultSessionTimeoutMillis = 61000
			var defaultMaxPollIntervalMillis = 61000
			expectedConfig := &ConsumerTopicConfig{
				ClientID:              tt.args.conf.ClientID,
				GroupID:               tt.args.conf.GroupID,
				Marshaler:             FromFormatter(JSONFormatter{}),
				ReadTimeoutMillis:     &defaultReadTimeoutMillis,
				ProcessTimeoutMillis:  &defaultProcessTimeoutMillis,
				SessionTimeoutMillis:  &defaultSessionTimeoutMillis,
				MaxPollIntervalMillis: &defaultMaxPollIntervalMillis,
			}
			ignoreOpts := cmpopts.IgnoreFields(ConsumerTopicConfig{}, "Topic", "Topics")
			assertEqual(t, tt.args.conf, expectedConfig, ignoreOpts)
			assertEqual(t, tt.args.conf.topics(), tt.expectedTopics)
		})
	}
}

func Test_getDefaultProducerTopicConfig(t *testing.T) {
	type args struct {
		conf *ProducerTopicConfig
	}
	tests := []struct {
		name    string
		args    args
		wantErr bool
	}{
		{
			name: "missing required field (topic) => error",
			args: args{conf: &ProducerTopicConfig{
				ClientID: "test",
			}},
			wantErr: true,
		},
		{
			name: "has minimum required fields => no error",
			args: args{conf: &ProducerTopicConfig{
				ClientID: "test",
				Topic:    "test_topic",
			},
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer recoverThenFail(t)
			err := getDefaultProducerTopicConfig(tt.args.conf)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			if tt.wantErr {
				return
			}
			expectedConfig := &ProducerTopicConfig{
				ClientID:     tt.args.conf.ClientID,
				Topic:        tt.args.conf.Topic,
				Marshaler:    FromFormatter(JSONFormatter{}),
				NagleDisable: new(true),
			}
			assertEqual(t, tt.args.conf, expectedConfig)
		})
	}
}

func Test_getDefaultConsumerTopicConfigSpecialCase(t *testing.T) {
	type args struct {
		conf *ConsumerTopicConfig
	}
	tests := []struct {
		name string
		args args
		want *ConsumerTopicConfig
	}{
		{
			name: "has minimum required fields with negative CacheTime => no error (adjusted to default)",
			args: args{conf: &ConsumerTopicConfig{
				ClientID:             "test",
				GroupID:              "test_group",
				Topic:                "test_topic",
				ProcessTimeoutMillis: new(60000),
			}},
			want: &ConsumerTopicConfig{
				ClientID:              "test",
				GroupID:               "test_group",
				Topic:                 "test_topic",
				Marshaler:             FromFormatter(JSONFormatter{}),
				ReadTimeoutMillis:     new(1000),
				ProcessTimeoutMillis:  new(60000),
				SessionTimeoutMillis:  new(61000),
				MaxPollIntervalMillis: new(61000),
			},
		},
		{
			name: "has minimum required fields with negative buffer => no error",
			args: args{conf: &ConsumerTopicConfig{
				ClientID: "test",
				GroupID:  "test_group",
				Topic:    "test_topic",
			}},
			want: &ConsumerTopicConfig{
				ClientID:              "test",
				GroupID:               "test_group",
				Topic:                 "test_topic",
				Marshaler:             FromFormatter(JSONFormatter{}),
				ReadTimeoutMillis:     new(1000),
				ProcessTimeoutMillis:  new(60000),
				SessionTimeoutMillis:  new(61000),
				MaxPollIntervalMillis: new(61000),
			},
		},
		{
			name: "has minimum required fields with positive ProcessTimeoutMillis",
			args: args{conf: &ConsumerTopicConfig{
				ClientID:              "test",
				GroupID:               "test_group",
				Topic:                 "test_topic",
				ReadTimeoutMillis:     new(100),
				AutoCommitIntervalMs:  new(12000),
				ProcessTimeoutMillis:  new(60000),
				SessionTimeoutMillis:  new(61000),
				MaxPollIntervalMillis: new(61000),
			}},
			want: &ConsumerTopicConfig{
				ClientID:              "test",
				GroupID:               "test_group",
				Topic:                 "test_topic",
				Marshaler:             FromFormatter(JSONFormatter{}),
				ReadTimeoutMillis:     new(100),
				AutoCommitIntervalMs:  new(12000),
				ProcessTimeoutMillis:  new(60000),
				SessionTimeoutMillis:  new(61000),
				MaxPollIntervalMillis: new(61000),
			},
		},
		{
			name: "has minimum required fields with positive AutoCommitIntervalMs",
			args: args{conf: &ConsumerTopicConfig{
				ClientID:             "test",
				GroupID:              "test_group",
				Topic:                "test_topic",
				AutoCommitIntervalMs: new(123),
				ProcessTimeoutMillis: new(60000),
			}},
			want: &ConsumerTopicConfig{
				ClientID:              "test",
				GroupID:               "test_group",
				Topic:                 "test_topic",
				Marshaler:             FromFormatter(JSONFormatter{}),
				ReadTimeoutMillis:     new(1000),
				AutoCommitIntervalMs:  new(123),
				ProcessTimeoutMillis:  new(60000),
				SessionTimeoutMillis:  new(61000),
				MaxPollIntervalMillis: new(61000),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer recoverThenFail(t)
			err := getDefaultConsumerTopicConfig(tt.args.conf)
			require.NoError(t, err)
			assertEqual(t, tt.args.conf, tt.want)
		})
	}
}

func Test_getDefaultProducerTopicConfigSpecialCase(t *testing.T) {
	type args struct {
		conf *ProducerTopicConfig
	}
	var tests []struct {
		name string
		args args
		want *ProducerTopicConfig
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer recoverThenFail(t)
			err := getDefaultProducerTopicConfig(tt.args.conf)
			require.NoError(t, err)
			assertEqual(t, tt.args.conf, tt.want)
		})
	}
}

func Test_makeProducerConfig_AlwaysSetsLingerMillis(t *testing.T) {
	for _, linger := range []int{-1, 0, 25} {
		cfgMap, err := makeProducerConfig(
			Config{BootstrapServers: []string{"localhost:9092"}},
			ProducerTopicConfig{ClientID: "c", Topic: "t", LingerMillis: linger},
		)
		require.NoError(t, err)
		got, ok := cfgMap[lingerMs]
		require.True(t, ok, "linger.ms should always be set")
		require.Equal(t, linger, got)
	}
}

// TestConfig_UnupdatedFormatterKey_Behavior demonstrates Acceptance Criterion 1:
// what happens in application code and on the wire when a service upgrades from zkafka v2 to v3
// without updating its config formatter wiring.
func TestConfig_UnupdatedFormatterKey_Behavior(t *testing.T) {
	// v2 JSON config used string "formatter" (and "schemaRegistry") keys.
	legacyConsumerJSON := []byte(`{
		"ClientID": "orders-consumer",
		"GroupID": "team/orders/reader",
		"Topic": "orders",
		"Formatter": "avro_schema_registry",
		"SchemaRegistry": {"URL": "http://schema-registry:8081"}
	}`)
	legacyProducerJSON := []byte(`{
		"ClientID": "orders-producer",
		"Topic": "orders",
		"Formatter": "avro_schema_registry"
	}`)

	t.Run("strict JSON decoding fails loudly on removed Formatter key", func(t *testing.T) {
		var cfg ConsumerTopicConfig
		dec := json.NewDecoder(bytes.NewReader(legacyConsumerJSON))
		dec.DisallowUnknownFields()
		err := dec.Decode(&cfg)
		require.Error(t, err)
		require.ErrorContains(t, err, `unknown field "Formatter"`)
	})

	t.Run("JSON string in Marshaler key fails loudly during unmarshal", func(t *testing.T) {
		var cfg ConsumerTopicConfig
		err := json.Unmarshal([]byte(`{"ClientID":"c","GroupID":"g","Topic":"t","Marshaler":"avro_schema_registry"}`), &cfg)
		require.Error(t, err)
		require.ErrorContains(t, err, "cannot unmarshal string")
	})

	t.Run("lenient JSON decoding drops legacy Formatter key so wire format defaults to JSON", func(t *testing.T) {
		// Standard encoding/json.Unmarshal ignores unknown fields, leaving Marshaler nil.
		var pCfg ProducerTopicConfig
		require.NoError(t, json.Unmarshal(legacyProducerJSON, &pCfg))
		require.Nil(t, pCfg.Marshaler)
		require.Nil(t, pCfg.Marshal)

		// Producer: defaults to JSON and writes JSON bytes onto the wire instead of Avro/Confluent binary.
		m := resolveMarshaler(pCfg.Marshaler, pCfg.Marshal, nil)
		wireBytes, err := m.Marshal(MarshalRequest{Topic: pCfg.Topic, Value: testJSONEvent{Name: "order-1", Age: 5}})
		require.NoError(t, err)
		require.JSONEq(t, `{"name":"order-1","age":5}`, string(wireBytes))

		// Consumer: defaults to JSON, so decoding a Confluent wire-format Avro message (magic byte 0x00 + 4-byte schema ID)
		// fails loudly with a JSON syntax error rather than silently producing corrupt zero values.
		var cCfg ConsumerTopicConfig
		require.NoError(t, json.Unmarshal(legacyConsumerJSON, &cCfg))
		require.Nil(t, cCfg.Marshaler)
		require.Nil(t, cCfg.Unmarshal)

		confluentWireAvro := []byte{0x00, 0x00, 0x00, 0x00, 0x01, 0x0e, 'o', 'r', 'd', 'e', 'r', '-', '1', 0x0a}
		msg := &Message{
			Topic:     cCfg.Topic,
			Value:     confluentWireAvro,
			Marshaler: resolveMarshaler(cCfg.Marshaler, nil, cCfg.Unmarshal),
		}
		var out testJSONEvent
		err = msg.Decode(&out)
		require.Error(t, err)
		require.ErrorContains(t, err, "invalid character")
	})
}
