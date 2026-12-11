package zkafka

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/mock/gomock"
)

func TestNewClient(t *testing.T) {
	defer recoverThenFail(t)
	type args struct {
		conf Config
	}
	tests := []struct {
		name string
		args args
		want *Client
	}{
		{
			name: "empty config",
			want: &Client{
				readers:          make(map[string]*KReader),
				writers:          make(map[string]*KWriter),
				logger:           NoopLogger{},
				producerProvider: defaultConfluentProducerProvider{}.NewProducer,
				consumerProvider: defaultConfluentConsumerProvider{}.NewConsumer,
			},
		},
		{
			name: "some config",
			args: args{
				conf: Config{
					BootstrapServers: []string{"test"},
				},
			},
			want: &Client{
				conf: Config{
					BootstrapServers: []string{"test"},
				},
				readers:          make(map[string]*KReader),
				writers:          make(map[string]*KWriter),
				logger:           NoopLogger{},
				producerProvider: defaultConfluentProducerProvider{}.NewProducer,
				consumerProvider: defaultConfluentConsumerProvider{}.NewConsumer,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer recoverThenFail(t)
			got := NewClient(tt.args.conf)
			require.Equal(t, tt.want.conf, got.conf)
			require.Equal(t, tt.want.readers, got.readers)
			require.Equal(t, tt.want.writers, got.writers)
			require.Equal(t, tt.want.logger, got.logger)
		})
	}
}

func TestClient_WithOptions(t *testing.T) {
	defer recoverThenFail(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()
	type fakeTracerProvider struct {
		trace.TracerProvider
		Salt int
	}
	type fakePropagator struct {
		propagation.TextMapPropagator
		Salt int
	}

	tp := fakeTracerProvider{Salt: 123}
	p := fakePropagator{Salt: 456}
	lprep := func(ctx context.Context, meta LifecyclePreProcessingMeta) (context.Context, error) {
		return ctx, errors.New("7")
	}
	lpostp := func(ctx context.Context, meta LifecyclePostProcessingMeta) error {
		return errors.New("8")
	}
	lposta := func(ctx context.Context, meta LifecyclePostAckMeta) error {
		return errors.New("9")
	}

	hooks := LifecycleHooks{
		PreProcessing:  lprep,
		PostProcessing: lpostp,
		PostAck:        lposta,
	}

	c := NewClient(Config{},
		WithClientLogger(NoopLogger{}),
		WithClientTracerProvider(tp),
		WithClientTextMapPropagator(p),
		WithClientLifecycleHooks(hooks),
		WithKafkaGroupPrefix("servicename"))

	require.NotNil(t, c.logger, "WithLogger should set logger successfully")
	require.Equal(t, tp, c.tp)
	require.Equal(t, p, c.p)
	_, err := c.lifecycle.PreProcessing(context.Background(), LifecyclePreProcessingMeta{})
	require.Error(t, err, errors.New("7"))
	err = c.lifecycle.PostProcessing(context.Background(), LifecyclePostProcessingMeta{})
	require.Error(t, err, errors.New("8"))
	err = c.lifecycle.PostAck(context.Background(), LifecyclePostAckMeta{})
	require.Error(t, err, errors.New("9"))
	require.NotEmpty(t, c.groupPrefix, "group prefix should be set")
}

func TestClient_Reader(t *testing.T) {
	defer recoverThenFail(t)
	type fields struct {
		conf             Config
		readers          map[string]*KReader
		writers          map[string]*KWriter
		logger           Logger
		producerProvider confluentProducerProvider
		consumerProvider confluentConsumerProvider
	}
	type args struct {
		ctx         context.Context
		topicConfig ConsumerTopicConfig
		opts        []ReaderOption
	}
	tests := []struct {
		name    string
		fields  fields
		args    args
		want    *KReader
		wantErr string
	}{
		{
			name: "create new KReader with overridden Brokers, error from consumer provider",
			fields: fields{
				consumerProvider: defaultConfluentConsumerProvider{}.NewConsumer,
				readers:          make(map[string]*KReader),
			},
			args: args{
				topicConfig: ConsumerTopicConfig{
					ClientID:         "test-id",
					GroupID:          "group",
					Topic:            "topic",
					BootstrapServers: []string{"remotehost:8080"},
					AdditionalProps:  map[string]any{"not.a.real.property": 1},
				},
			},
			wantErr: "No such configuration property",
		},
		{
			name: "create new KReader with missing topic results in error",
			fields: fields{
				conf: Config{BootstrapServers: []string{"localhost:9092"}},
				readers: map[string]*KReader{
					"test-config": {isClosed: true},
				},
				consumerProvider: defaultConfluentConsumerProvider{}.NewConsumer,
				logger:           NoopLogger{},
			},
			args: args{
				ctx:         t.Context(),
				topicConfig: ConsumerTopicConfig{ClientID: "test-config", GroupID: "group"},
			},
			wantErr: "invalid config, no topics specified",
		},

		{
			name: "create new KReader for closed KReader",
			fields: fields{
				conf: Config{BootstrapServers: []string{"localhost:9092"}},
				readers: map[string]*KReader{
					"test-config": {isClosed: true},
				},
				consumerProvider: defaultConfluentConsumerProvider{}.NewConsumer,
				logger:           NoopLogger{},
			},
			args: args{
				ctx:         context.TODO(),
				topicConfig: ConsumerTopicConfig{ClientID: "test-config", GroupID: "group", Topic: "topic"},
				opts:        []ReaderOption{func(s *ReaderSettings) { s.Marshaler = FromFormatter(stringFormatter{}) }},
			},
			want: &KReader{
				topicConfig: ConsumerTopicConfig{
					ClientID: "test-config",
					GroupID:  "group",
					Topic:    "topic",
					// some sensible default filled out by the client
					Marshaler:             FromFormatter(jsonFormatter{}),
					ReadTimeoutMillis:     new(1000),
					ProcessTimeoutMillis:  new(60000),
					SessionTimeoutMillis:  new(61000),
					MaxPollIntervalMillis: new(61000),
				},
				logger:    NoopLogger{},
				marshaler: FromFormatter(stringFormatter{}),
			},
			wantErr: "",
		},
		{
			name: "create new KReader for closed KReader with default overrides",
			fields: fields{
				conf: Config{BootstrapServers: []string{"localhost:9092"}},
				readers: map[string]*KReader{
					"test-config": {isClosed: true},
				},
				consumerProvider: defaultConfluentConsumerProvider{}.NewConsumer,
				logger:           NoopLogger{},
			},
			args: args{
				ctx:         context.TODO(),
				topicConfig: ConsumerTopicConfig{ClientID: "test-config", GroupID: "group", Topic: "topic", ReadTimeoutMillis: new(10000), ProcessTimeoutMillis: new(10000), SessionTimeoutMillis: new(20000), MaxPollIntervalMillis: new(21000)},
				opts:        []ReaderOption{func(s *ReaderSettings) { s.Marshaler = FromFormatter(stringFormatter{}) }},
			},
			want: &KReader{
				topicConfig: ConsumerTopicConfig{
					ClientID: "test-config",
					GroupID:  "group",
					Topic:    "topic",
					// some sensible default filled out by the client
					Marshaler:             FromFormatter(jsonFormatter{}),
					ReadTimeoutMillis:     new(10000),
					ProcessTimeoutMillis:  new(10000),
					SessionTimeoutMillis:  new(20000),
					MaxPollIntervalMillis: new(21000),
				},
				logger:    NoopLogger{},
				marshaler: FromFormatter(stringFormatter{}),
			},
			wantErr: "",
		},

		{
			name: "invalid configuration should return error",
			args: args{
				topicConfig: ConsumerTopicConfig{ClientID: "test", Topic: "topic"},
			},
			wantErr: "group name cannot be empty",
		},
		{
			name: "get from cache",
			fields: fields{
				readers: map[string]*KReader{
					"test-config": {},
				},
			},
			args: args{
				topicConfig: ConsumerTopicConfig{
					ClientID: "test-config",
					GroupID:  "group",
					Topic:    "topic",
				},
			},
			want:    &KReader{},
			wantErr: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &Client{
				conf:    tt.fields.conf,
				readers: tt.fields.readers,
				writers: tt.fields.writers,
				logger:  tt.fields.logger,

				consumerProvider: tt.fields.consumerProvider,
				producerProvider: tt.fields.producerProvider,
			}
			got, err := c.Reader(tt.args.ctx, tt.args.topicConfig, tt.args.opts...)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			gotReader, ok := got.(*KReader)
			if err == nil && ok {
				if gotReader.consumer != nil {
					t.Cleanup(func() { _ = gotReader.Close() })
				}
				assertEqual(t, gotReader.topicConfig, tt.want.topicConfig)
				assertEqual(t, gotReader.logger, tt.want.logger)
				assertEqual(t, gotReader.marshaler, tt.want.marshaler)
			}
		})
	}
}

func TestClient_Writer(t *testing.T) {
	type fields struct {
		conf             Config
		readers          map[string]*KReader
		writers          map[string]*KWriter
		logger           Logger
		producerProvider confluentProducerProvider
	}
	type args struct {
		ctx         context.Context
		topicConfig ProducerTopicConfig
		opts        []WriterOption
	}
	tests := []struct {
		name    string
		fields  fields
		args    args
		want    *KWriter
		wantErr string
	}{
		{
			name: "create new KWriter with overridden Brokers, error from producer provider",
			fields: fields{
				producerProvider: defaultConfluentProducerProvider{}.NewProducer,
				writers:          make(map[string]*KWriter),
				conf: Config{
					SaslUsername: new("test-user"),
					SaslPassword: new("test-password"),
				},
			},
			args: args{
				topicConfig: ProducerTopicConfig{
					ClientID:         "test-id",
					Topic:            "topic",
					BootstrapServers: []string{"remotehost:8080"},
					AdditionalProps:  map[string]any{"not.a.real.property": 1},
				},
			},
			wantErr: "No such configuration property",
		},
		{
			name: "create new KWriter for closed writer",
			fields: fields{
				conf: Config{BootstrapServers: []string{"localhost:9092"}},
				writers: map[string]*KWriter{
					"test-id": {isClosed: true},
				},
				producerProvider: defaultConfluentProducerProvider{}.NewProducer,
				logger:           NoopLogger{},
			},
			args: args{
				topicConfig: ProducerTopicConfig{ClientID: "test-id", Topic: "topic"},
				opts:        []WriterOption{func(s *WriterSettings) { s.Marshaler = FromFormatter(stringFormatter{}) }},
			},
			want: &KWriter{
				topicConfig: ProducerTopicConfig{
					ClientID: "test-id",
					Topic:    "topic",
					// some sensible default filled out by the client
					Marshaler:    FromFormatter(jsonFormatter{}),
					NagleDisable: new(true),
					LingerMillis: 0,
				},
				logger:    NoopLogger{},
				tracer:    noop.TracerProvider{}.Tracer(""),
				p:         propagation.TraceContext{},
				marshaler: FromFormatter(stringFormatter{}),
			},
			wantErr: "",
		},
		{
			name: "create new KWriter for closed writer with default overrides",
			fields: fields{
				conf: Config{BootstrapServers: []string{"localhost:9092"}},
				writers: map[string]*KWriter{
					"test-id": {isClosed: true},
				},
				producerProvider: defaultConfluentProducerProvider{}.NewProducer,
				logger:           NoopLogger{},
			},
			args: args{
				topicConfig: ProducerTopicConfig{ClientID: "test-id", Topic: "topic", LingerMillis: 1, NagleDisable: new(false)},
				opts:        []WriterOption{func(s *WriterSettings) { s.Marshaler = FromFormatter(stringFormatter{}) }},
			},
			want: &KWriter{
				topicConfig: ProducerTopicConfig{
					ClientID: "test-id",
					Topic:    "topic",
					// some sensible default filled out by the client
					Marshaler:    FromFormatter(jsonFormatter{}),
					NagleDisable: new(false),
					LingerMillis: 1,
				},
				logger:    NoopLogger{},
				tracer:    noop.TracerProvider{}.Tracer(""),
				p:         propagation.TraceContext{},
				marshaler: FromFormatter(stringFormatter{}),
			},
			wantErr: "",
		},
		{
			name: "invalid configuration should return error",
			args: args{
				topicConfig: ProducerTopicConfig{Topic: "topic"},
			},
			wantErr: "invalid config, ClientID",
		},
		{
			name: "invalid configuration (missing topic) should return error",
			args: args{
				topicConfig: ProducerTopicConfig{ClientID: "test-id"},
			},
			wantErr: "invalid config, missing topic name",
		},
		{
			name: "get from cache",
			fields: fields{
				writers: map[string]*KWriter{
					"test-id-topic": {},
				},
			},
			args: args{
				topicConfig: ProducerTopicConfig{ClientID: "test-id", Topic: "topic"},
			},
			want:    &KWriter{},
			wantErr: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer recoverThenFail(t)
			c := &Client{
				conf:             tt.fields.conf,
				readers:          tt.fields.readers,
				writers:          tt.fields.writers,
				logger:           tt.fields.logger,
				producerProvider: tt.fields.producerProvider,
			}
			got, err := c.Writer(tt.args.ctx, tt.args.topicConfig, tt.args.opts...)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			if got == nil && tt.want == nil {
				return
			}
			gotKWriter := got.(*KWriter)
			require.NotNil(t, gotKWriter)
			if gotKWriter.producer != nil {
				t.Cleanup(gotKWriter.Close)
			}

			assertEqual(t, gotKWriter.topicConfig, tt.want.topicConfig)
			assertEqual(t, gotKWriter.logger, tt.want.logger)
			assertEqual(t, gotKWriter.marshaler, tt.want.marshaler)
		})
	}
}

func TestClient_Close(t *testing.T) {
	mc := newMockCluster(t)
	newWriter := func() *KWriter {
		w, err := newWriter(writerArgs{
			cfg:              Config{BootstrapServers: []string{mc.BootstrapServers()}},
			producerProvider: defaultConfluentProducerProvider{}.NewProducer,
		})
		require.NoError(t, err)
		return w
	}
	type fields struct {
		Mutex   *sync.Mutex
		conf    Config
		readers map[string]*KReader
		writers map[string]*KWriter
	}

	// a confluent consumer errors if closed twice, which makes the client's close of r1 fail
	r1 := newMockClusterReader(t, mc, ConsumerTopicConfig{Topic: "topic"}, NoopLogger{})
	require.NoError(t, r1.consumer.Close())
	r2 := newMockClusterReader(t, mc, ConsumerTopicConfig{Topic: "topic"}, NoopLogger{})
	tests := []struct {
		name    string
		wantErr bool
		fields  fields
	}{
		{
			name:   "no readers/writers => no error",
			fields: fields{},
		},
		{
			name:    "with readers/writers => no error",
			wantErr: true,
			fields: fields{
				readers: map[string]*KReader{
					"r1": r1,
					"r2": r2,
				},
				writers: map[string]*KWriter{
					"w1": newWriter(),
					"w2": newWriter(),
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer recoverThenFail(t)
			c := &Client{
				conf:    tt.fields.conf,
				readers: tt.fields.readers,
				writers: tt.fields.writers,
			}
			err := c.Close()
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			for _, w := range c.writers {
				require.True(t, w.isClosed, "clients writer should be closed")
			}
			for _, r := range c.readers {
				require.True(t, r.isClosed, "clients reader should be closed")
			}
		})
	}
}

func Test_makeConfig_Consumer(t *testing.T) {
	type args struct {
		conf        Config
		topicConfig ConsumerTopicConfig
		prefix      string
	}
	tests := []struct {
		name    string
		args    args
		want    kafka.ConfigMap
		wantErr string
	}{
		{
			name: "missing bootstrap",
			args: args{
				conf: Config{},
				topicConfig: ConsumerTopicConfig{
					ClientID:    "clientid",
					GroupID:     "group",
					Topic:       "",
					Marshaler:   FromFormatter(stringFormatter{}),
					Transaction: true,
				},
			},
			wantErr: "invalid consumer config, missing bootstrap server addresses",
		},

		{
			name: "with transaction",
			args: args{
				conf: Config{
					BootstrapServers: []string{"http://localhost:8080", "https://localhost:8081"},
				},
				topicConfig: ConsumerTopicConfig{
					ClientID:    "clientid",
					GroupID:     "group",
					Topic:       "",
					Marshaler:   FromFormatter(stringFormatter{}),
					Transaction: true,
				},
			},
			want: kafka.ConfigMap{
				"bootstrap.servers":        "http://localhost:8080,https://localhost:8081",
				"isolation.level":          "read_committed",
				"enable.auto.offset.store": false,
				"enable.auto.commit":       true,
				"group.id":                 "group",
				"client.id":                "clientid",
			},
		},
		{
			name: "with DeliveryTimeoutMs and AutoCommitIntervalMs",
			args: args{
				conf: Config{
					BootstrapServers: []string{"http://localhost:8080", "https://localhost:8081"},
				},
				topicConfig: ConsumerTopicConfig{
					ClientID:             "clientid",
					GroupID:              "group",
					AutoCommitIntervalMs: new(200),
				},
			},
			want: kafka.ConfigMap{
				"bootstrap.servers":        "http://localhost:8080,https://localhost:8081",
				"enable.auto.commit":       true,
				"enable.auto.offset.store": false,
				"group.id":                 "group",
				"client.id":                "clientid",
				"auto.commit.interval.ms":  200,
			},
		},
		{
			name: "with AdditionalProperties",
			args: args{
				conf: Config{
					BootstrapServers: []string{"http://localhost:8080"},
				},
				topicConfig: ConsumerTopicConfig{
					ClientID:             "clientid",
					GroupID:              "group",
					AutoCommitIntervalMs: new(200),
					AdditionalProps: map[string]any{
						"stewarts.random.property.not.included.in.topicconfig": 123,
					},
				},
			},
			want: kafka.ConfigMap{
				"bootstrap.servers":        "http://localhost:8080",
				"enable.auto.commit":       true,
				"enable.auto.offset.store": false,
				"group.id":                 "group",
				"client.id":                "clientid",
				"auto.commit.interval.ms":  200,
				"stewarts.random.property.not.included.in.topicconfig": 123,
			},
		},
		{
			name: "with AdditionalProperties that are floats (if not handled cause errors in confluent go)",
			args: args{
				conf: Config{
					BootstrapServers: []string{"http://localhost:8080"},
					SaslUsername:     new("username"),
					SaslPassword:     new("password"),
				},
				prefix: "xxxx",
				topicConfig: ConsumerTopicConfig{
					ClientID: "clientid",
					GroupID:  "group",
					AdditionalProps: map[string]any{
						"auto.commit.interval.ms": float32(20),
						"linger.ms":               float64(5),
					},
				},
			},
			want: kafka.ConfigMap{
				"bootstrap.servers":        "http://localhost:8080",
				"enable.auto.commit":       true,
				"enable.auto.offset.store": false,
				"group.id":                 "xxxx.group",
				"client.id":                "clientid",
				"auto.commit.interval.ms":  20,
				"linger.ms":                5,
				"sasl.mechanism":           "SCRAM-SHA-256",
				"sasl.password":            "password",
				"sasl.username":            "username",
				"security.protocol":        "SASL_SSL",
			},
		},
		{
			name: "with sasl override empty",
			args: args{
				conf: Config{
					BootstrapServers: []string{"http://localhost:8080"},
					SaslUsername:     new("username"),
					SaslPassword:     new("password"),
				},
				prefix: "xxxx",
				topicConfig: ConsumerTopicConfig{
					ClientID:     "clientid",
					GroupID:      "group",
					SaslUsername: new(""),
				},
			},
			want: kafka.ConfigMap{
				"bootstrap.servers":        "http://localhost:8080",
				"enable.auto.commit":       true,
				"enable.auto.offset.store": false,
				"group.id":                 "xxxx.group",
				"client.id":                "clientid",
			},
		},
		{
			name: "with sasl override override name",
			args: args{
				conf: Config{
					BootstrapServers: []string{"http://localhost:8080"},
					SaslUsername:     new("username"),
					SaslPassword:     new("password"),
				},
				prefix: "xxxx",
				topicConfig: ConsumerTopicConfig{
					ClientID:     "clientid",
					GroupID:      "group",
					SaslUsername: new("usernameOverride"),
				},
			},
			want: kafka.ConfigMap{
				"bootstrap.servers":        "http://localhost:8080",
				"enable.auto.commit":       true,
				"enable.auto.offset.store": false,
				"group.id":                 "xxxx.group",
				"client.id":                "clientid",
				"sasl.mechanism":           "SCRAM-SHA-256",
				"sasl.password":            "password",
				"sasl.username":            "usernameOverride",
				"security.protocol":        "SASL_SSL",
			},
		},
		{
			name: "with sasl override override pwd",
			args: args{
				conf: Config{
					BootstrapServers: []string{"http://localhost:8080"},
					SaslUsername:     new("username"),
					SaslPassword:     new("password"),
				},
				prefix: "xxxx",
				topicConfig: ConsumerTopicConfig{
					ClientID:     "clientid",
					GroupID:      "group",
					SaslPassword: new("passwordOverride"),
				},
			},
			want: kafka.ConfigMap{
				"bootstrap.servers":        "http://localhost:8080",
				"enable.auto.commit":       true,
				"enable.auto.offset.store": false,
				"group.id":                 "xxxx.group",
				"client.id":                "clientid",
				"sasl.mechanism":           "SCRAM-SHA-256",
				"sasl.password":            "passwordOverride",
				"sasl.username":            "username",
				"security.protocol":        "SASL_SSL",
			},
		},
		{
			name: "with sasl override override both",
			args: args{
				conf: Config{
					BootstrapServers: []string{"http://localhost:8080"},
					SaslUsername:     new("username"),
					SaslPassword:     new("password"),
				},
				prefix: "xxxx",
				topicConfig: ConsumerTopicConfig{
					ClientID:     "clientid",
					GroupID:      "group",
					SaslUsername: new("usernameOverride"),
					SaslPassword: new("passwordOverride"),
				},
			},
			want: kafka.ConfigMap{
				"bootstrap.servers":        "http://localhost:8080",
				"enable.auto.commit":       true,
				"enable.auto.offset.store": false,
				"group.id":                 "xxxx.group",
				"client.id":                "clientid",
				"sasl.mechanism":           "SCRAM-SHA-256",
				"sasl.password":            "passwordOverride",
				"sasl.username":            "usernameOverride",
				"security.protocol":        "SASL_SSL",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer recoverThenFail(t)
			got, err := makeConsumerConfig(tt.args.conf, tt.args.topicConfig, tt.args.prefix)
			if tt.wantErr == "" {
				require.NoError(t, err)
				assertEqual(t, got, tt.want)
			} else {
				require.ErrorContains(t, err, tt.wantErr)
			}
		})
	}
}

func Test_makeConfig_Producer(t *testing.T) {
	type args struct {
		conf        Config
		topicConfig ProducerTopicConfig
	}
	tests := []struct {
		name    string
		args    args
		want    kafka.ConfigMap
		wantErr string
	}{
		{
			name: "with missing bootstrap config",
			args: args{
				conf: Config{},
				topicConfig: ProducerTopicConfig{
					ClientID:    "clientid",
					Topic:       "yyy",
					Transaction: true,
				},
			},
			wantErr: "invalid producer config, missing bootstrap server addresses",
		},

		{
			name: "with transaction",
			args: args{
				conf: Config{
					BootstrapServers: []string{"http://localhost:8080", "https://localhost:8081"},
				},
				topicConfig: ProducerTopicConfig{
					ClientID:    "clientid",
					Topic:       "yyy",
					Transaction: true,
				},
			},
			want: kafka.ConfigMap{
				"bootstrap.servers":                     "http://localhost:8080,https://localhost:8081",
				"enable.idempotence":                    true,
				"request.required.acks":                 -1,
				"max.in.flight.requests.per.connection": 1,
				"client.id":                             "clientid-yyy",
				"linger.ms":                             0,
			},
		},
		{
			name: "with DeliveryTimeoutMs and AutoCommitIntervalMs",
			args: args{
				conf: Config{
					BootstrapServers: []string{"http://localhost:8080", "https://localhost:8081"},
				},
				topicConfig: ProducerTopicConfig{
					ClientID:          "clientid",
					Topic:             "zzz",
					DeliveryTimeoutMs: new(100),
				},
			},
			want: kafka.ConfigMap{
				"bootstrap.servers":   "http://localhost:8080,https://localhost:8081",
				"client.id":           "clientid-zzz",
				"delivery.timeout.ms": 100,
				"enable.idempotence":  true,
				"linger.ms":           0,
			},
		},
		{
			name: "with AdditionalProperties",
			args: args{
				conf: Config{
					BootstrapServers: []string{"http://localhost:8080"},
				},
				topicConfig: ProducerTopicConfig{
					ClientID:          "clientid",
					Topic:             "zzz",
					DeliveryTimeoutMs: new(100),
					AdditionalProps: map[string]any{
						"stewarts.random.property.not.included.in.topicconfig": 123,
					},
				},
			},
			want: kafka.ConfigMap{
				"bootstrap.servers":   "http://localhost:8080",
				"enable.idempotence":  true,
				"client.id":           "clientid-zzz",
				"delivery.timeout.ms": 100,
				"stewarts.random.property.not.included.in.topicconfig": 123,
				"linger.ms": 0,
			},
		},
		{
			name: "with AdditionalProperties that are floats (if not handled cause errors in confluent go)",
			args: args{
				conf: Config{
					BootstrapServers: []string{"http://localhost:8080"},
					SaslUsername:     new("username"),
					SaslPassword:     new("password"),
				},
				topicConfig: ProducerTopicConfig{
					ClientID:            "clientid",
					Topic:               "abc",
					DeliveryTimeoutMs:   new(100),
					EnableIdempotence:   new(false),
					RequestRequiredAcks: new("all"),
					AdditionalProps: map[string]any{
						"auto.commit.interval.ms": float32(20),
						"linger.ms":               float64(5),
					},
				},
			},
			want: kafka.ConfigMap{
				"bootstrap.servers":       "http://localhost:8080",
				"client.id":               "clientid-abc",
				"enable.idempotence":      false,
				"delivery.timeout.ms":     100,
				"auto.commit.interval.ms": 20,
				"linger.ms":               5,
				"request.required.acks":   "all",
				"sasl.mechanism":          "SCRAM-SHA-256",
				"sasl.password":           "password",
				"sasl.username":           "username",
				"security.protocol":       "SASL_SSL",
			},
		},
		{
			name: "with sasl override empty",
			args: args{
				conf: Config{
					BootstrapServers: []string{"http://localhost:8080"},
					SaslUsername:     new("username"),
					SaslPassword:     new("password"),
				},
				topicConfig: ProducerTopicConfig{
					ClientID:     "clientid",
					Topic:        "xxx",
					SaslUsername: new(""),
				},
			},
			want: kafka.ConfigMap{
				"bootstrap.servers":  "http://localhost:8080",
				"client.id":          "clientid-xxx",
				"enable.idempotence": true,
				"linger.ms":          0,
			},
		},
		{
			name: "with sasl override override name",
			args: args{
				conf: Config{
					BootstrapServers: []string{"http://localhost:8080"},
					SaslUsername:     new("username"),
					SaslPassword:     new("password"),
				},
				topicConfig: ProducerTopicConfig{
					ClientID:     "clientid",
					Topic:        "xxx",
					SaslUsername: new("usernameOverride"),
				},
			},
			want: kafka.ConfigMap{
				"bootstrap.servers":  "http://localhost:8080",
				"client.id":          "clientid-xxx",
				"enable.idempotence": true,
				"sasl.mechanism":     "SCRAM-SHA-256",
				"sasl.password":      "password",
				"sasl.username":      "usernameOverride",
				"security.protocol":  "SASL_SSL",
				"linger.ms":          0,
			},
		},
		{
			name: "with sasl override override pwd",
			args: args{
				conf: Config{
					BootstrapServers: []string{"http://localhost:8080"},
					SaslUsername:     new("username"),
					SaslPassword:     new("password"),
				},
				topicConfig: ProducerTopicConfig{
					ClientID:     "clientid",
					Topic:        "xxx",
					SaslPassword: new("passwordOverride"),
				},
			},
			want: kafka.ConfigMap{
				"bootstrap.servers":  "http://localhost:8080",
				"client.id":          "clientid-xxx",
				"enable.idempotence": true,
				"sasl.mechanism":     "SCRAM-SHA-256",
				"sasl.password":      "passwordOverride",
				"sasl.username":      "username",
				"security.protocol":  "SASL_SSL",
				"linger.ms":          0,
			},
		},
		{
			name: "with sasl override override both",
			args: args{
				conf: Config{
					BootstrapServers: []string{"http://localhost:8080"},
					SaslUsername:     new("username"),
					SaslPassword:     new("password"),
				},
				topicConfig: ProducerTopicConfig{
					ClientID:     "clientid",
					Topic:        "xxx",
					SaslUsername: new("usernameOverride"),
					SaslPassword: new("passwordOverride"),
				},
			},
			want: kafka.ConfigMap{
				"bootstrap.servers":  "http://localhost:8080",
				"client.id":          "clientid-xxx",
				"enable.idempotence": true,
				"sasl.mechanism":     "SCRAM-SHA-256",
				"sasl.password":      "passwordOverride",
				"sasl.username":      "usernameOverride",
				"security.protocol":  "SASL_SSL",
				"linger.ms":          0,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer recoverThenFail(t)
			got, err := makeProducerConfig(tt.args.conf, tt.args.topicConfig)
			if tt.wantErr == "" {
				require.NoError(t, err)
				assertEqual(t, got, tt.want)
			} else {
				require.ErrorContains(t, err, tt.wantErr)
			}
		})
	}
}

func assertEqual(t *testing.T, got, want any, opts ...cmp.Option) {
	t.Helper()
	// topic configs hold a FromFormatter adapter; compare the formatter it wraps rather than refusing the unexported field
	opts = append(opts, cmp.AllowUnexported(formatterMarshaler{}))
	if diff := cmp.Diff(got, want, opts...); diff != "" {
		diff = fmt.Sprintf("\ngot: -\nwant: +\n%s", diff)
		t.Fatal(diff)
	}
}

func recoverThenFail(t *testing.T) {
	t.Helper()
	if r := recover(); r != nil {
		fmt.Print(string(debug.Stack()))
		t.Fatal(r)
	}
}

func TestClient_ReaderWriter_PerDirectionCallbacksAndSettingsOverrides(t *testing.T) {
	t.Parallel()
	mc := newMockCluster(t)
	c := newMockClusterClient(t, mc)

	t.Run("TopicConfig Marshal/Unmarshal callbacks override Marshaler", func(t *testing.T) {
		t.Parallel()
		topic := newMockTopic(t, mc, 1)
		w, err := c.Writer(t.Context(), ProducerTopicConfig{
			ClientID:  "w1",
			Topic:     topic,
			Marshaler: FromFormatter(jsonFormatter{}),
			Marshal: func(v any) ([]byte, error) {
				return []byte("cb:" + v.(string)), nil
			},
		})
		require.NoError(t, err)
		_, err = w.Write(t.Context(), "hello")
		require.NoError(t, err)

		readerCfg := mockReaderConfig(topic)
		readerCfg.Marshaler = FromFormatter(jsonFormatter{})
		readerCfg.Unmarshal = func(data []byte, v any) error {
			*(v.(*string)) = "decoded:" + string(data)
			return nil
		}
		r, err := c.Reader(t.Context(), readerCfg)
		require.NoError(t, err)

		var out string
		require.NoError(t, readOne(t, r).Decode(&out))
		require.Equal(t, "decoded:cb:hello", out)
	})

	t.Run("WriterSettings.Marshal and ReaderSettings.Unmarshal override topicConfig callbacks", func(t *testing.T) {
		t.Parallel()
		topic := newMockTopic(t, mc, 1)
		w, err := c.Writer(t.Context(), ProducerTopicConfig{
			ClientID: "w2",
			Topic:    topic,
			Marshal:  func(v any) ([]byte, error) { return []byte("wrong"), nil },
		}, func(s *WriterSettings) {
			s.Marshal = func(v any) ([]byte, error) { return []byte("opt:" + v.(string)), nil }
		})
		require.NoError(t, err)
		_, err = w.Write(t.Context(), "world")
		require.NoError(t, err)

		readerCfg := mockReaderConfig(topic)
		readerCfg.Unmarshal = func([]byte, any) error { return errors.New("should be overridden") }
		r, err := c.Reader(t.Context(), readerCfg, func(s *ReaderSettings) {
			s.Unmarshal = func(data []byte, v any) error {
				*(v.(*string)) = "opt-decoded:" + string(data)
				return nil
			}
		})
		require.NoError(t, err)

		var out string
		require.NoError(t, readOne(t, r).Decode(&out))
		require.Equal(t, "opt-decoded:opt:world", out)
	})
}
