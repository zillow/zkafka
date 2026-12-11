module github.com/zillow/zkafka/fakezkafka

go 1.27

require (
	github.com/google/uuid v1.6.0
	github.com/stretchr/testify v1.12.1
	github.com/zillow/zkafka/v3 v3.0.0-alpha.1
	go.opentelemetry.io/otel v1.48.0
	go.opentelemetry.io/otel/trace v1.48.0
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/confluentinc/confluent-kafka-go/v2 v2.16.1 // indirect
	github.com/sony/gobreaker/v2 v2.4.0 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/sync v0.25.0 // indirect
)

// Release ordering: tag github.com/zillow/zkafka/v3 first, bump the requirement above, drop this replace directive,
// then tag fakezkafka/v0.0.X.
replace github.com/zillow/zkafka/v3 => ../
