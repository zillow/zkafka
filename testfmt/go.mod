module github.com/zillow/zkafka/v3/testfmt

go 1.27

require (
	github.com/confluentinc/confluent-kafka-go/v2 v2.16.1
	github.com/heetch/avro v0.4.79
	github.com/stretchr/testify v1.12.1
	github.com/zillow/zfmt/zfmtavro v1.0.0-alpha.1
	github.com/zillow/zfmt/zfmtbytes v1.0.0-alpha.1
	github.com/zillow/zfmt/zfmtjson v1.0.0-alpha.1
	github.com/zillow/zfmt/zfmtproto v1.0.0-alpha.1
	github.com/zillow/zkafka/v3 v3.0.0
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/actgardner/gogen-avro/v10 v10.2.1 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/sony/gobreaker/v2 v2.4.0 // indirect
	go.opentelemetry.io/otel v1.47.0 // indirect
	go.opentelemetry.io/otel/trace v1.47.0 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/sync v0.25.0 // indirect
)

// The zfmt integration tests live in their own module so zkafka itself carries no zfmt dependency.
replace github.com/zillow/zkafka/v3 => ../
