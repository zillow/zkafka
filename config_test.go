package zkafka

import (
	"encoding/json"
	"errors"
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

// TestConfig_UnupdatedV2Config_FailsLoudly verifies Acceptance Criterion 1:
// when a service upgrades from zkafka v2 to v3 without updating its JSON topic config
// (leaving Formatter, SchemaRegistry, or SchemaID set), Client.Reader and Client.Writer fail
// loudly with a migration error instead of silently falling back to JSON.
func TestConfig_UnupdatedV2Config_FailsLoudly(t *testing.T) {
	client := NewClient(Config{BootstrapServers: []string{"localhost:9092"}})
	defer func() { require.NoError(t, client.Close()) }()

	consumerCases := []struct {
		name    string
		rawJSON string
		wantErr string
	}{
		{
			name:    "legacy Formatter key",
			rawJSON: `{"ClientID":"orders-consumer","GroupID":"team/orders/reader","Topic":"orders","Formatter":"avro_schema_registry"}`,
			wantErr: `Formatter ("avro_schema_registry") was removed in v3`,
		},
		{
			name:    "legacy SchemaRegistry key",
			rawJSON: `{"ClientID":"orders-consumer","GroupID":"team/orders/reader","Topic":"orders","SchemaRegistry":{"URL":"http://schema-registry:8081"}}`,
			wantErr: "SchemaRegistry was removed in v3",
		},
		{
			name:    "legacy SchemaID key",
			rawJSON: `{"ClientID":"orders-consumer","GroupID":"team/orders/reader","Topic":"orders","SchemaID":42}`,
			wantErr: "SchemaID (42) was removed in v3",
		},
	}
	for _, tc := range consumerCases {
		t.Run("Reader/"+tc.name, func(t *testing.T) {
			var cfg ConsumerTopicConfig
			require.NoError(t, json.Unmarshal([]byte(tc.rawJSON), &cfg))
			r, err := client.Reader(t.Context(), cfg)
			require.Nil(t, r)
			require.ErrorContains(t, err, tc.wantErr)
			_, isPerm := errors.AsType[*permError](err)
			require.True(t, isPerm, "un-updated config error should be permanent")
		})
	}

	producerCases := []struct {
		name    string
		rawJSON string
		wantErr string
	}{
		{
			name:    "legacy Formatter key",
			rawJSON: `{"ClientID":"orders-producer","Topic":"orders","Formatter":"avro_schema_registry"}`,
			wantErr: `Formatter ("avro_schema_registry") was removed in v3`,
		},
		{
			name:    "legacy SchemaRegistry key",
			rawJSON: `{"ClientID":"orders-producer","Topic":"orders","SchemaRegistry":{"URL":"http://schema-registry:8081"}}`,
			wantErr: "SchemaRegistry was removed in v3",
		},
		{
			name:    "legacy SchemaID key",
			rawJSON: `{"ClientID":"orders-producer","Topic":"orders","SchemaID":42}`,
			wantErr: "SchemaID (42) was removed in v3",
		},
	}
	for _, tc := range producerCases {
		t.Run("Writer/"+tc.name, func(t *testing.T) {
			var cfg ProducerTopicConfig
			require.NoError(t, json.Unmarshal([]byte(tc.rawJSON), &cfg))
			w, err := client.Writer(t.Context(), cfg)
			require.Nil(t, w)
			require.ErrorContains(t, err, tc.wantErr)
			_, isPerm := errors.AsType[*permError](err)
			require.True(t, isPerm, "un-updated config error should be permanent")
		})
	}

	t.Run("JSON string in Marshaler key fails loudly during unmarshal", func(t *testing.T) {
		var cfg ConsumerTopicConfig
		err := json.Unmarshal([]byte(`{"ClientID":"c","GroupID":"g","Topic":"t","Marshaler":"avro_schema_registry"}`), &cfg)
		require.Error(t, err)
		require.ErrorContains(t, err, "cannot unmarshal string")
	})

	t.Run("clean v3 JSON config succeeds and defaults to JSON", func(t *testing.T) {
		var cCfg ConsumerTopicConfig
		require.NoError(t, json.Unmarshal([]byte(`{"ClientID":"c","GroupID":"g","Topic":"t"}`), &cCfg))
		require.NoError(t, getDefaultConsumerTopicConfig(&cCfg))
		require.Equal(t, FromFormatter(JSONFormatter{}), cCfg.Marshaler)

		var pCfg ProducerTopicConfig
		require.NoError(t, json.Unmarshal([]byte(`{"ClientID":"p","Topic":"t"}`), &pCfg))
		require.NoError(t, getDefaultProducerTopicConfig(&pCfg))
		require.Equal(t, FromFormatter(JSONFormatter{}), pCfg.Marshaler)
	})
}
