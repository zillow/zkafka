package zkafka

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"testing"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/stretchr/testify/require"
	mock_confluent "github.com/zillow/zkafka/v3/mocks/confluent"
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
				consumerProvider: mockConfluentConsumerProvider{err: true}.NewConsumer,
				readers:          make(map[string]*KReader),
			},
			args: args{
				topicConfig: ConsumerTopicConfig{
					ClientID:         "test-id",
					GroupID:          "group",
					Topic:            "topic",
					BootstrapServers: []string{"remotehost:8080"},
				},
			},
			wantErr: "fake error",
		},
		{
			name: "create new KReader with missing topic results in error",
			fields: fields{
				conf: Config{BootstrapServers: []string{"localhost:9092"}},
				readers: map[string]*KReader{
					"test-config": {isClosed: true},
				},
				consumerProvider: mockConfluentConsumerProvider{c: MockKafkaConsumer{ID: "stew"}}.NewConsumer,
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
				consumerProvider: mockConfluentConsumerProvider{c: MockKafkaConsumer{ID: "stew"}}.NewConsumer,
				logger:           NoopLogger{},
			},
			args: args{
				ctx:         context.TODO(),
				topicConfig: ConsumerTopicConfig{ClientID: "test-config", GroupID: "group", Topic: "topic"},
				opts:        []ReaderOption{func(s *ReaderSettings) { s.Marshaler = FromFormatter(stringFormatter{}) }},
			},
			want: &KReader{
				consumer: MockKafkaConsumer{ID: "stew"},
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
				consumerProvider: mockConfluentConsumerProvider{c: MockKafkaConsumer{ID: "stew"}}.NewConsumer,
				logger:           NoopLogger{},
			},
			args: args{
				ctx:         context.TODO(),
				topicConfig: ConsumerTopicConfig{ClientID: "test-config", GroupID: "group", Topic: "topic", ReadTimeoutMillis: new(10000), ProcessTimeoutMillis: new(10000), SessionTimeoutMillis: new(20000), MaxPollIntervalMillis: new(21000)},
				opts:        []ReaderOption{func(s *ReaderSettings) { s.Marshaler = FromFormatter(stringFormatter{}) }},
			},
			want: &KReader{
				consumer: MockKafkaConsumer{ID: "stew"},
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

				assertEqual(t, gotReader.topicConfig, tt.want.topicConfig)
				a, aOk := tt.want.consumer.(MockKafkaConsumer)

				b, bOk := gotReader.consumer.(MockKafkaConsumer)
				if aOk && bOk {
					assertEqual(t, a, b, cmpopts.IgnoreUnexported(MockKafkaConsumer{}))
				}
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
				producerProvider: mockConfluentProducerProvider{err: true}.NewProducer,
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
				},
			},
			wantErr: "fake error",
		},
		{
			name: "create new KWriter for closed writer",
			fields: fields{
				conf: Config{BootstrapServers: []string{"localhost:9092"}},
				writers: map[string]*KWriter{
					"test-id": {isClosed: true},
				},
				producerProvider: mockConfluentProducerProvider{}.NewProducer,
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
				producerProvider: mockConfluentProducerProvider{}.NewProducer,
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

			assertEqual(t, gotKWriter.topicConfig, tt.want.topicConfig)
			assertEqual(t, gotKWriter.logger, tt.want.logger)
			assertEqual(t, gotKWriter.marshaler, tt.want.marshaler)
		})
	}
}

func TestClient_Close(t *testing.T) {
	p := MockKafkaProducer{ID: "d"}
	mockConsumer := MockKafkaConsumer{ID: "a", errClose: errors.New("error")}
	type fields struct {
		Mutex   *sync.Mutex
		conf    Config
		readers map[string]*KReader
		writers map[string]*KWriter
	}

	m := mockConfluentConsumerProvider{
		c: mockConsumer,
	}.NewConsumer
	r1, err := newReader(readerArgs{
		cfg: Config{BootstrapServers: []string{"localhost:9092"}},
		cCfg: ConsumerTopicConfig{
			Marshaler: FromFormatter(stringFormatter{}),
		},
		consumerProvider: m,
		marshaler:        FromFormatter(stringFormatter{}),
		l:                &NoopLogger{},
	})
	require.NoError(t, err)
	r2, err := newReader(readerArgs{
		cfg: Config{BootstrapServers: []string{"localhost:9092"}},
		cCfg: ConsumerTopicConfig{
			Marshaler: FromFormatter(stringFormatter{}),
		},
		consumerProvider: m,
		marshaler:        FromFormatter(stringFormatter{}),
		l:                &NoopLogger{},
	})
	require.NoError(t, err)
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
					"w1": {producer: p},
					"w2": {producer: p},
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

func TestClient_ConsumerProviderOptionAllowsForInjectionOfCustomConsumer(t *testing.T) {
	defer recoverThenFail(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	cfg := Config{}
	ccfg := ConsumerTopicConfig{
		ClientID:         "test-id",
		GroupID:          "group",
		Topic:            "topic",
		BootstrapServers: []string{"remotehost:8080"},
	}
	mockConsumer := mock_confluent.NewMockKafkaConsumer(ctrl)
	mockConsumer.EXPECT().SubscribeTopics(gomock.Any(), gomock.Any()).MaxTimes(1)
	mockConsumer.EXPECT().ReadMessage(gomock.Any()).Return(&kafka.Message{
		Key: []byte("hello"),
	}, nil).AnyTimes()
	mockConsumer.EXPECT().Close().MaxTimes(1)

	c := NewClient(cfg,
		WithConsumerProvider(func(config map[string]any) (KafkaConsumer, error) {
			return mockConfluentConsumerProvider{
				c: mockConsumer,
			}.NewConsumer(nil)
		}),
	)

	reader, err := c.Reader(context.Background(), ccfg)
	require.NoError(t, err)

	msg, err := reader.Read(context.Background())
	require.NoError(t, err)
	require.Equal(t, new("hello"), msg.Key)
}

type mockConfluentConsumerProvider struct {
	c   KafkaConsumer
	err bool
}

func (p mockConfluentConsumerProvider) NewConsumer(_ kafka.ConfigMap) (KafkaConsumer, error) {
	err := errors.New("fake error")
	if !p.err {
		err = nil
	}
	return p.c, err
}

type mockConfluentProducerProvider struct {
	c   KafkaProducer
	err bool
}

func (p mockConfluentProducerProvider) NewProducer(_ kafka.ConfigMap) (KafkaProducer, error) {
	err := errors.New("fake error")
	if !p.err {
		err = nil
	}
	return p.c, err
}

var _ KafkaConsumer = (*MockKafkaConsumer)(nil)

type MockKafkaConsumer struct {
	ID       string
	err      error
	errClose error
}

func (m MockKafkaConsumer) SubscribeTopics(_ []string, _ kafka.RebalanceCb) error {
	return m.err
}

func (MockKafkaConsumer) Commit() ([]kafka.TopicPartition, error) {
	return nil, nil
}

func (MockKafkaConsumer) StoreOffsets(_ []kafka.TopicPartition) ([]kafka.TopicPartition, error) {
	return nil, nil
}

func (m MockKafkaConsumer) ReadMessage(_ time.Duration) (*kafka.Message, error) {
	return nil, nil
}

func (m MockKafkaConsumer) Close() error {
	return m.errClose
}

func (m MockKafkaConsumer) Assignment() (partitions []kafka.TopicPartition, err error) {
	return nil, nil
}

func (m MockKafkaConsumer) Seek(partition kafka.TopicPartition, timeoutMs int) error {
	return nil
}

func (m MockKafkaConsumer) AssignmentLost() bool {
	return false
}

type MockKafkaProducer struct {
	ID  string
	err error
}

func (m MockKafkaProducer) Produce(_ *kafka.Message, _ chan kafka.Event) error {
	return m.err
}

func (m MockKafkaProducer) Close() {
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
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	var produced []byte
	mockProd := mock_confluent.NewMockKafkaProducer(ctrl)
	mockProd.EXPECT().Produce(gomock.Any(), gomock.Any()).DoAndReturn(func(msg *kafka.Message, dc chan kafka.Event) error {
		produced = append([]byte(nil), msg.Value...)
		go func() { dc <- msg }()
		return nil
	}).Times(2)
	mockProd.EXPECT().Close().AnyTimes()

	mockCons := mock_confluent.NewMockKafkaConsumer(ctrl)
	mockCons.EXPECT().SubscribeTopics(gomock.Any(), gomock.Any()).AnyTimes()
	mockCons.EXPECT().ReadMessage(gomock.Any()).DoAndReturn(func(time.Duration) (*kafka.Message, error) {
		return &kafka.Message{
			TopicPartition: kafka.TopicPartition{Topic: new("cb-topic")},
			Value:          produced,
		}, nil
	}).Times(2)
	mockCons.EXPECT().Close().AnyTimes()

	c := NewClient(
		Config{BootstrapServers: []string{"localhost:9092"}},
		WithProducerProvider(func(map[string]any) (KafkaProducer, error) { return mockProd, nil }),
		WithConsumerProvider(func(map[string]any) (KafkaConsumer, error) { return mockCons, nil }),
	)
	defer func() { require.NoError(t, c.Close()) }()

	// 1. TopicConfig Marshal/Unmarshal callbacks override Marshaler.
	w1, err := c.Writer(t.Context(), ProducerTopicConfig{
		ClientID:  "w1",
		Topic:     "cb-topic",
		Marshaler: FromFormatter(jsonFormatter{}),
		Marshal: func(v any) ([]byte, error) {
			return []byte("cb:" + v.(string)), nil
		},
	})
	require.NoError(t, err)
	_, err = w1.Write(t.Context(), "hello")
	require.NoError(t, err)
	require.Equal(t, []byte("cb:hello"), produced)

	r1, err := c.Reader(t.Context(), ConsumerTopicConfig{
		ClientID:  "r1",
		GroupID:   "g1",
		Topic:     "cb-topic",
		Marshaler: FromFormatter(jsonFormatter{}),
		Unmarshal: func(data []byte, v any) error {
			*(v.(*string)) = "decoded:" + string(data)
			return nil
		},
	})
	require.NoError(t, err)
	msg1, err := r1.Read(t.Context())
	require.NoError(t, err)
	var out1 string
	require.NoError(t, msg1.Decode(&out1))
	require.Equal(t, "decoded:cb:hello", out1)

	// 2. WriterSettings.Marshal and ReaderSettings.Unmarshal override topicConfig callbacks.
	w2, err := c.Writer(t.Context(), ProducerTopicConfig{
		ClientID: "w2",
		Topic:    "cb-topic",
		Marshal:  func(v any) ([]byte, error) { return []byte("wrong"), nil },
	}, func(s *WriterSettings) {
		s.Marshal = func(v any) ([]byte, error) { return []byte("opt:" + v.(string)), nil }
	})
	require.NoError(t, err)
	_, err = w2.Write(t.Context(), "world")
	require.NoError(t, err)
	require.Equal(t, []byte("opt:world"), produced)

	r2, err := c.Reader(t.Context(), ConsumerTopicConfig{
		ClientID:  "r2",
		GroupID:   "g2",
		Topic:     "cb-topic",
		Unmarshal: func([]byte, any) error { return errors.New("should be overridden") },
	}, func(s *ReaderSettings) {
		s.Unmarshal = func(data []byte, v any) error {
			*(v.(*string)) = "opt-decoded:" + string(data)
			return nil
		}
	})
	require.NoError(t, err)
	msg2, err := r2.Read(t.Context())
	require.NoError(t, err)
	var out2 string
	require.NoError(t, msg2.Decode(&out2))
	require.Equal(t, "opt-decoded:opt:world", out2)
}
