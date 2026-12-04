module github.com/zillow/zkafka/v3/example

go 1.27

require (
	github.com/google/uuid v1.6.0
	github.com/zillow/zfmt/zfmtjson v1.0.0-alpha.1
	github.com/zillow/zkafka/v3 v3.0.0
	github.com/zillow/zkafka/zkafkasr v0.0.0
)

require (
	github.com/Azure/azure-sdk-for-go/sdk/azcore v1.24.0 // indirect
	github.com/Azure/azure-sdk-for-go/sdk/azidentity v1.15.0 // indirect
	github.com/Azure/azure-sdk-for-go/sdk/internal v1.13.0 // indirect
	github.com/AzureAD/microsoft-authentication-library-for-go v1.10.1 // indirect
	github.com/bahlo/generic-list-go v0.2.0 // indirect
	github.com/buger/jsonparser v1.6.1 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/cockroachdb/apd/v3 v3.2.3 // indirect
	github.com/confluentinc/confluent-avro-go/v2 v2.32.0 // indirect
	github.com/confluentinc/confluent-kafka-go/v2 v2.16.1 // indirect
	github.com/go-viper/mapstructure/v2 v2.5.0 // indirect
	github.com/golang-jwt/jwt/v5 v5.4.0 // indirect
	github.com/golang/protobuf v1.5.4 // indirect
	github.com/invopop/jsonschema v0.14.0 // indirect
	github.com/jhump/protoreflect v1.19.0 // indirect
	github.com/jhump/protoreflect/v2 v2.0.1 // indirect
	github.com/json-iterator/go v1.1.12 // indirect
	github.com/kylelemons/godebug v1.1.0 // indirect
	github.com/modern-go/concurrent v0.0.0-20180306012644-bacd9c7ef1dd // indirect
	github.com/modern-go/reflect2 v1.0.2 // indirect
	github.com/pb33f/go-yaml v0.2.0 // indirect
	github.com/pb33f/ordered-map/v2 v2.3.2 // indirect
	github.com/petermattis/goid v0.0.0-20261130150734-ea4830277a12 // indirect
	github.com/pkg/browser v0.0.0-20240102092130-5ac0b6a4141c // indirect
	github.com/santhosh-tekuri/jsonschema/v5 v5.3.1 // indirect
	github.com/sony/gobreaker/v2 v2.4.0 // indirect
	go.opentelemetry.io/otel v1.47.0 // indirect
	go.opentelemetry.io/otel/trace v1.47.0 // indirect
	golang.org/x/crypto v0.59.0 // indirect
	golang.org/x/net v0.63.0 // indirect
	golang.org/x/oauth2 v0.38.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
	google.golang.org/genproto v0.0.0-20261130183617-828f6ef09496 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

// The examples are their own module so that the zkafka module itself carries no
// serialization dependency: the marshaler is chosen here, at the call site.
//
// The zfmt formatter modules require Go 1.27, so this module does too. The zkafka module itself has no zfmt
// dependency and stays on its own Go version.
//
// TODO: drop the zkafka replace directive once github.com/zillow/zkafka/v3 is released.
replace (
	github.com/zillow/zkafka/v3 => ../
	github.com/zillow/zkafka/zkafkasr => ../zkafkasr
)
