# Changelog

All notable changes to this project will be documented in this file.

This project adheres to Semantic Versioning.

## 3.0.0 (Unreleased)

Breaking: formatter selection by `zfmt.FormatterType` string is replaced by marshaler values and per-direction
callbacks passed in code, schema registry support moves to the separate `github.com/zillow/zkafka/zkafkasr` module,
options become settings structs with unused helpers removed, and the root module path moves from
`github.com/zillow/zkafka/v2` to `github.com/zillow/zkafka/v3`. All modules require Go 1.27.

### Marshalers and per-direction callbacks

1. Removed the dependency on `github.com/zillow/zfmt`. The `zkafka` module imports no serialization library beyond
   `encoding/json/v2`, so a service that only sends JSON no longer links protobuf, avro or the schema registry serdes.
   `zkafka` + `zfmt` integration tests live in their own `testfmt` module with coverage stitched into `cover.out`.
2. New `Marshaler` interface: `Marshal(MarshalRequest) ([]byte, error)` and `Unmarshal(UnmarshalRequest) error`. The
   request structs carry the topic and have exported fields (`Topic`, `Value`, `Data`, `Target`), so marshalers can be
   implemented, called and mocked outside zkafka.
3. New `Formatter` interface for topic-agnostic formatters (`Marshal(v any) ([]byte, error)`,
   `Unmarshal(data []byte, v any) error`), matching `zsqs`'s `Formatter`, along with `FromFormatter(f)` to adapt a
   `Formatter` to a `Marshaler`. Every zfmt formatter module (`zfmtjson`, `zfmtproto`, `zfmtavro`, `zfmtbytes`,
   `v1.0.0-alpha.2` and later) satisfies `Formatter`. The method is spelled `Marshal`: the legacy root
   `github.com/zillow/zfmt` v1.x module used `Marshall`, so custom formatters must rename it and legacy root `zfmt` v1.x
   formatters do not satisfy `Formatter`.
4. Per-direction callbacks override `Marshaler` when set:
   - `ConsumerTopicConfig.Unmarshal func(data []byte, v any) error` (and `ReaderSettings.Unmarshal`)
   - `ProducerTopicConfig.Marshal func(v any) ([]byte, error)` (and `WriterSettings.Marshal`)
   Precedence is `callback > Marshaler > JSON`. Method values from zfmt formatters (e.g. `Unmarshal: f.Unmarshal`)
   satisfy the callbacks directly.
5. An unexported `encoding/json/v2` formatter is the default when `Marshaler` and callbacks are nil, starting from
   `encoding/json.DefaultOptionsV1()` for `encoding/json` (v1)-compatible encoding (numeric nanosecond
   `time.Duration`, legacy `omitempty` semantics, `[N]byte` as JSON arrays, HTML escaping, nil slices/maps as `null`,
   deterministic key ordering, and case-insensitive field matching) with stricter decoding/encoding checks that
   reject invalid UTF-8 and duplicate object member names. Use `zfmtjson.Formatter{}` if you need an explicit JSON
   `Formatter` value.
6. The v2 `Formatter`, `SchemaRegistry`, and `SchemaID` fields, `GetFormatter()` / `GetSchemaID()` accessors, and
   `CustomFmt`, `AvroSchemaRegistry`, `ProtoSchemaRegistry`, and `JSONSchemaRegistry` constants are removed. Both topic
   configs gain `Marshaler Marshaler` (deliberately named `Marshaler` rather than `Formatter` so stale v2 Go struct
   literals fail to compile and JSON strings in a `Marshaler` key fail to unmarshal) plus their per-direction callback.
7. Topic configs are no longer plain data: the format and the schema registry URL can't be decoded from YAML or
   environment variables any more. Choose the marshaler in code, from your own config values if they vary by
   environment, and remove legacy `Formatter` / `SchemaRegistry` / `SchemaID` keys from config files. Note: because Go's
   `encoding/json` ignores unknown object fields by default, leaving those v2 keys in a JSON/YAML config file will
   silently fall back to JSON unless you remove them or decode configs with strict unknown-field rejection (for example
   `DisallowUnknownFields` or `json.RejectUnknownMembers(true)`).
8. `RFormatterOption` / `WFormatterOption` are removed. Override the marshaler or callback per reader/writer via
   `ReaderOption` (`func(*ReaderSettings)`) or `WriterOption` (`func(*WriterSettings)`).

### Schema registry (`zkafkasr`)

1. Separate Go module `github.com/zillow/zkafka/zkafkasr` (`zkafkasr/go.mod`) provides `NewAvroMarshaler`,
   `NewProtoMarshaler` and `NewJSONMarshaler`, each taking a `zkafkasr.Config` (was `zkafka.SchemaRegistryConfig`) and
   returning `(zkafka.Marshaler, func(), error)`. The cleanup closes the marshaler's serializer and deserializer (not
   the schema registry client) and fits wire's provider cleanup convention. A missing URL, an avro marshaler with
   neither schema set, or an avro schema that doesn't parse is an error at construction rather than on the first read
   or write.
2. When `Config.Client` is nil, `zkafkasr` shares one `schemaregistry.Client` (and its schema and ID caches) per `URL`
   across marshalers. Set `Config.Client` to supply an explicit client instance.
3. The avro marshaler uses confluent-kafka-go's `serde/avrov3`, backed by
   `github.com/confluentinc/confluent-avro-go`, Confluent's maintained fork of the archived `hamba/avro`. Generated
   types keep the same `avro` struct tags.
4. The avro marshaler parses its schemas once at construction and caches the registered schema ID per topic, so writes
   no longer re-parse the schema per message. The resolved-schema cache by schema ID from 2.3.1 is kept for reads.
5. Errors name the package and the failing step, for example `zkafkasr: get avro schema id for topic orders: ...`.

### Options and settings structs

1. All option types are now `func(*<Scope>Settings)` over exported settings structs:
   - `ClientSettings` + `type ClientOption func(*ClientSettings)` (renamed from `Option`)
   - `ReaderSettings` + `type ReaderOption func(*ReaderSettings)`
   - `WriterSettings` + `type WriterOption func(*WriterSettings)`
   - `WriteSettings` + `type WriteOption func(*WriteSettings)` + `NewWriteSettings(opts ...WriteOption)`
   - `WorkFactorySettings` + `type WorkFactoryOption func(*WorkFactorySettings)`
   - `WorkSettings` (with `DeadLetter *DeadLetterSettings`, `Speedup uint`, `CircuitBreakAfter uint`) + `type WorkOption func(*WorkSettings)`
2. `WorkFactory.Create` and `WorkFactory.CreateWithFunc` now return `(*Work, error)`. `ConsumerTopicConfig.DeadLetterTopicConfig`
   stays as-is; `WorkFactory.Create` seeds `WorkSettings.DeadLetter` from it **before** running caller `WorkOption`s so
   options can inspect, extend, or clear it, and validates the final dead-letter topic config before returning.
3. Dropped deprecated and unused/comproot-only helpers (still settable via the corresponding settings struct):
   - `CircuitBreakAfter`, `CircuitBreakFor`
   - `DisableCircuitBreaker()`, `DisableBusyLoopBreaker()`, `WithDisableBusyLoopBreaker`
   - `WithDeadLetterTopic`, `WithWorkTextMapPropagator`, `WithWorkLifecycleHooks`, `LifecycleHooksOption`
   - `RFormatterOption`, `WFormatterOption`
4. Renamed remaining helpers for `With`-prefix uniformity:
   - `LoggerOption` → `WithClientLogger`
   - `WithClientTracerProviderOption` → `WithClientTracerProvider`
   - `KafkaGroupPrefixOption` → `WithKafkaGroupPrefix`
   - `Speedup` → `WithSpeedup` (takes `uint`, was `uint16`; matches `zsqs`)
5. Renamed `Message` → `Msg` on `LifecyclePostReadMeta`, `LifecyclePostReadImmediateMeta`, and
   `LifecyclePreProcessingMeta` so every lifecycle metadata struct uses `Msg` consistently (matching
   `LifecyclePostProcessingMeta.Msg` and `zsqs`).
6. The confluent-kafka-go seam is private, so zkafka's public API no longer exposes confluent-kafka-go client types and
   a confluent-kafka-go major version bump stays behind zkafka. Removed:
   - the `KafkaConsumer` and `KafkaProducer` interfaces
   - `WithConsumerProvider`, `WithProducerProvider`, and `ClientSettings.ConsumerProvider` / `ProducerProvider`
   - the `mocks/confluent` package (`MockKafkaConsumer`, `MockKafkaProducer`)
   - the `KReader` and `KWriter` types, which had no exported constructor. Use the `Reader` and `Writer` interfaces
     the `Client` returns instead of asserting `.(*zkafka.KReader)`. `Reader` gains `Assignments(ctx)`, which was
     only on `KReader`, so custom `Reader` implementations must add it.

   To fake Kafka in tests, mock at the `Reader` / `Writer` / `ClientProvider` layer (`mocks.MockReader`,
   `mocks.MockWriter`, `mocks.MockClientProvider`), which keeps confluent-kafka-go out of your tests. For end-to-end
   tests without a broker, the new `github.com/zillow/zkafka/v3/fakezkafka` package is an in-memory `ClientProvider`
   whose topics behave like single-partition topics (see its README for what it doesn't simulate). For higher fidelity,
   point a real `Client` at confluent-kafka-go's in-process `kafka.NewMockCluster`. That ties your tests to
   confluent-kafka-go, and each consumer group join waits ~3s.

### Messages and writes

1. `Message.Key` is a `*string`, nil for a keyless message, replacing the `Key string` plus hidden nil flag.
2. `Message.Value`, `Message.Marshaler` and `Message.DoneFunc` are public fields. `Message.Value()` is removed; read the
   field, or `bytes.Clone(msg.Value)` for a copy. `Decode` uses JSON when `Marshaler` is nil, and `Done` does nothing
   when `DoneFunc` is nil.
3. `GetFakeMessage`, `GetMsgFromFake` and `FakeMessage` are removed: build a `Message` directly. `FakeClient` stays.
4. `Write`, `WriteKey` and `WriteRaw` take `opts ...WriteOption` (`type WriteOption func(*WriteSettings)`).
   `WithHeaders` keeps its name and returns a `WriteOption`. `NewWriteSettings(opts...)` lets other `Writer`
   implementations, such as test fakes, inspect the options a caller passed. The regenerated `mocks.MockWriter`
   matches the new signatures.
5. Fixed: dead-letter forwarding gave keyless messages an empty-string key, so they were partitioned by hash instead of
   round-robin. Keyless messages now stay keyless.
6. Fixed: `ProducerTopicConfig.LingerMillis` is now always written to `linger.ms` (including `0`).

### Other

1. The OTel instrumentation scope is `github.com/zillow/zkafka/v3` (was `.../v2`). Dashboards or monitors filtered on
   `otel.scope.name` need updating. The instrumentation version, previously hard-coded as `v1.0.0`, is no longer set.
2. The circuit breaker uses `github.com/sony/gobreaker/v2`. Behavior is unchanged, including `DisableCircuitBreak`
   counting as a success.
3. Dependencies are on their latest releases, including confluent-kafka-go v2.16.1 and otel v1.48.0.
4. The integration tests are their own module (`github.com/zillow/zkafka/v3/test`), so their generated heetch/avro and
   protobuf fixtures no longer enter importers' module graphs.
5. The examples are their own module (`github.com/zillow/zkafka/v3/example`) and show zfmt formatters chosen at the call
   site.

### Migration

```go
// before (v2)
import "github.com/zillow/zfmt"
cfg := zkafka.ConsumerTopicConfig{ClientID: "svc", GroupID: "g", Topic: "t", Formatter: zfmt.ProtoRawFmt}

// after (v3)
import "github.com/zillow/zfmt/zfmtproto"
cfg := zkafka.ConsumerTopicConfig{ClientID: "svc", GroupID: "g", Topic: "t",
	Marshaler: zkafka.FromFormatter(zfmtproto.RawFormatter{})}
// or as a per-direction callback:
cfg := zkafka.ConsumerTopicConfig{ClientID: "svc", GroupID: "g", Topic: "t",
	Unmarshal: (zfmtproto.RawFormatter{}).Unmarshal}
```

| v2 | v3 | Package |
|---|---|---|
| `zfmt.JSONFmt` (or unset) | leave `Marshaler`/`Marshal`/`Unmarshal` nil (default `encoding/json/v2`), or `zkafka.FromFormatter(zfmtjson.Formatter{})` | `zkafka` / `github.com/zillow/zfmt/zfmtjson` |
| `zfmt.StringFmt` | `zkafka.FromFormatter(zfmtbytes.Formatter{})` | `github.com/zillow/zfmt/zfmtbytes` |
| `zfmt.ProtoRawFmt` / `ProtoBase64Fmt` / `ProtoJSONFmt` | `zkafka.FromFormatter(zfmtproto.RawFormatter{})` / `Base64Formatter{}` / `JSONFormatter{}` | `github.com/zillow/zfmt/zfmtproto` |
| `zfmt.AvroFmt` | `zkafka.FromFormatter(zfmtavro.NewFormatter())` | `github.com/zillow/zfmt/zfmtavro` |
| `zfmt.AvroSchemaFmt` + `SchemaID` | `zkafka.FromFormatter(zfmtavro.NewSchematizedFormatter(id))` | `github.com/zillow/zfmt/zfmtavro` |
| `zfmt.JSONSchemaFmt` + `SchemaID` | `zkafkasr.NewJSONMarshaler(cfg)`; zfmt no longer ships a schematized JSON formatter | `github.com/zillow/zkafka/zkafkasr` |
| `zfmt.ProtoSchemaDeprecatedFmt` | Removed. It never interoperated with schema registry; use `zkafkasr.NewProtoMarshaler(cfg)` | `github.com/zillow/zkafka/zkafkasr` |
| `zkafka.AvroSchemaRegistry` + `SchemaRegistry` | `zkafkasr.NewAvroMarshaler(cfg)` | `github.com/zillow/zkafka/zkafkasr` |
| `zkafka.ProtoSchemaRegistry` + `SchemaRegistry` | `zkafkasr.NewProtoMarshaler(cfg)` | `github.com/zillow/zkafka/zkafkasr` |
| `zkafka.JSONSchemaRegistry` + `SchemaRegistry` | `zkafkasr.NewJSONMarshaler(cfg)` | `github.com/zillow/zkafka/zkafkasr` |
| `zkafka.SchemaRegistryConfig` / `SerializationConfig` / `DeserializationConfig` | `zkafkasr.Config` / `SerializationConfig` / `DeserializationConfig` | `github.com/zillow/zkafka/zkafkasr` |
| `zkafka.CustomFmt` + `WFormatterOption(f)` | `ProducerTopicConfig.Marshal` or `func(s *zkafka.WriterSettings) { s.Marshaler = ... }` | `zkafka` |
| `RFormatterOption(f)` | `ConsumerTopicConfig.Unmarshal` or `func(s *zkafka.ReaderSettings) { s.Marshaler = ... }` | `zkafka` |
| `cfg.GetFormatter()` / `cfg.GetSchemaID()` | `cfg.Marshaler` | `zkafka` |
| `msg.Key` (`string`) | `msg.Key` (`*string`, nil when keyless) | `zkafka` |
| `msg.Value()` | `msg.Value`, or `bytes.Clone(msg.Value)` | `zkafka` |
| `GetMsgFromFake(&FakeMessage{Key: k, ValueData: v, Marshaler: m})` | `&Message{Key: k, Value: encoded, Marshaler: m}` | `zkafka` |
| `WithHeaders(h)` (struct `WriteOption`) | `WithHeaders(h)` (`WriteOption` = `func(*WriteSettings)`) + `NewWriteSettings(opts...)` | `zkafka` |
| `Option` | `ClientOption` | `zkafka` |
| `WorkFactory.Create(...) *Work` / `CreateWithFunc(...) *Work` | `WorkFactory.Create(...) (*Work, error)` / `CreateWithFunc(...) (*Work, error)` | `zkafka` |
| `LifecyclePostReadMeta.Message` / `LifecyclePostReadImmediateMeta.Message` / `LifecyclePreProcessingMeta.Message` | `Msg` | `zkafka` |
| `LoggerOption(l)` | `WithClientLogger(l)` | `zkafka` |
| `WithClientTracerProviderOption(tp)` | `WithClientTracerProvider(tp)` | `zkafka` |
| `KafkaGroupPrefixOption(p)` | `WithKafkaGroupPrefix(p)` | `zkafka` |
| `Speedup(n)` | `WithSpeedup(n)` | `zkafka` |
| `DisableCircuitBreaker()` | `WithDisableCircuitBreaker(true)` | `zkafka` |
| `CircuitBreakAfter(n)` / `CircuitBreakFor(d)` | `func(s *zkafka.WorkSettings) { s.CircuitBreakAfter = n; s.CircuitBreakFor = d }` | `zkafka` |
| `DisableBusyLoopBreaker()` / `WithDisableBusyLoopBreaker(b)` | `func(s *zkafka.WorkSettings) { s.DisableBusyLoopBreaker = b }` | `zkafka` |
| `WithDeadLetterTopic(cfg)` | `ConsumerTopicConfig.DeadLetterTopicConfig` or `func(s *zkafka.WorkSettings) { s.DeadLetter = &zkafka.DeadLetterSettings{Topic: cfg} }` | `zkafka` |
| `WithWorkTextMapPropagator(p)` | `func(s *zkafka.WorkSettings) { s.TextMapPropagator = p }` | `zkafka` |
| `WithWorkLifecycleHooks(h)` / `LifecycleHooksOption(h)` | `func(s *zkafka.WorkFactorySettings) { s.LifecycleHooks = h }` | `zkafka` |

## 2.3.1 (Jul 24, 2026)

1. Cache resolved avro schemas in the schema-registry formatter. `avroSchemaRegistryFormatter.unmarshal` previously re-parsed the writer/reader schemas and re-ran `SchemaCompatibility.Resolve` on every message; `Resolve` fingerprints the whole schema (`Schema.String` over the entire tree), which is very expensive for large schemas. The resolved schema is now cached by the message's confluent schema ID and reused, so resolution runs once per schema ID instead of once per message. Expected to significantly improve consumer decode performance (CPU and allocations) for large schemas, with no behavior change.

## 2.3.0 (May 18, 2026)

1. Added `CircuitBreakerStateChanged` lifecycle hook invoked on every per-queue circuit breaker transition. The hook receives a `LifecycleCircuitBreakerStateChanged` payload carrying the previous and next `CircuitBreakerState` (`open`, `halfopen`, `closed`). Chained in `ChainLifecycleHooks`.

## 2.2.2 (Apr 26, 2026)

1. go1.26 upgrade
2. Updated direct deps
3. Updated golangci to use version 2 (updated github action)
4. Use go fix ./... to modernize codebase (use 1.26 features)

## 2.2.1 (June 30, 2025)

1. Updated dependencies (fix vulnerabilities)
2. Clearer error message `client.Reader()` when missing topic names

## 2.2.0 (March 9, 2025)

1. Added `WithWorkTextMapPropagator`
2. Updated module to go1.24
3. Updated dependencies 
4. Fixed linter

## 2.1.1 (Feb 13, 2025)

1. Forward/Backwards compatible schemas used to produce/consume messages were not being properly deserialized. 
   `Test_SchemaRegistryReal_Avro_AutoRegisterSchemas_OldProducerCanBeConsumedByNewConsumer` and `Test_SchemaRegistryReal_Avro_AutoRegisterSchemas_NewProducerCanBeConsumedByOldConsumer`
   demonstrated bug. Schema registry aware avro formatter was updated to reconcile the bug.

## 2.1.0 (Jan 23, 2025)

1. Include `DisableTracePropagation` as a WriterOption

## 2.0.5 (Jan 14, 2025)

1. Updated confluent-kafka-go-2.8.0

## 2.0.4 (Dec 19, 2024)

1. Bugfix in `ChainLifecycleHooks` where incorrect nil checks could result in panic
2. `go get -u` to upgrade deps

## 2.0.3 (Nov 22, 2024)

1. Updated `go.uber.org/mock` version `0.5.0` 
2. Updated `golang.org/x/sync` version `0.9.0`
3. Removed noisy log `Timed out on read`

## 2.0.2 (Nov 18, 2024)

1. Updated `confluent-kafka-go` version `2.6.1` along with other dependencies

## 2.0.1 (October 29, 2024)

1. Updated `confluent-kafka-go` version `2.6.0` to address security vulnerability.

## 2.0.0 (October 17, 2024)

1. Removed dependency on github.com/golang/mock (deprecated) in favor of github.com/uber-go/mock 
2. Bugfixes in `WithDisableCircuitBreaker` and `WithDisableBusyLoopBreaker` options implementation

## 1.3.0 (Sep 25, 2024)

1. Added `WithDisableCircuitBreaker` and `WithDisableBusyLoopBreaker` options. These are variants of the now deprecated `DisableCircuitBreaker`
and `DisableBusyLoopBreaker` options. They provide a booling parameter which is more convenient for usage with
code generation and for shimming with configuration.

## 1.2.0 (Sep 23, 2024)

1. Update to allow subject name specification (not just TopicNameStrategy)
1. Updated `avro_schema_registry` formatter deserialization to require passed in schema (less susceptible to errors from inferred target schema) 

## 1.1.0 (Sep 23, 2024)

1. Added support for schema registry (avro, proto, json). Extended `zfmt.FormatterType` types to include `avro_schema_registry`, `proto_schema_registry` and `json_schema_registry`
2. Added lifecycle function `LifecyclePostReadImmediate`
3. Added `workFactory.CreateWithFunc` which is a convenience work factory method for creating work using a callback instead of an interface (can reduce boilerplate) in some scenarios.
4. During the creation of readers/writers an error is now returned if bootstrap servers is empty
5. Updated golang version 1.23
6. Updated otel versions


## 1.0.2 (Sep 6, 2024)

1. Updated `WithDeadLetterTopic` option to borrow username and password from ConsumerTopicConfig when those issues aren't specified on DeadLetterTopicConfig

## 1.0.1 (Sep 3, 2024)

1. Added dlt topic name in error logs on dlt write failure

## 1.0.0 (July 2024)

Initial release to public github.com

Internal Releases Below
----

## 4.2.0 (June 2024)

1. Updated otel to v1.27
1. Updated semconv to v1.25

## 4.1.0 (May 2024)
1. Added consumer delay config `ProcessDelayMillis` this allows the consumption of messages, but delays processing until at least the configured delay has passed since the message was written.  Useful for intermediate dead letter messages.
1. Added ability to add headers via writer option (WithHeaders).
1. Updated so `linger.ms=0` is the default.
1. Updated so `socket.nagle.disable=true` is the default.
1. Increased `SessionTimeoutMillis` and `MaxPollIntervalMillis` defaults to be greater than `ProcessDelayMillis` so that an inadvertent long running processor doesn't cause a rebalance.
1. Updated confluent.Config's usage of `config.AdditionalProps`. They can now override any setting. Previously, some of the promoted configs couldn't be set via this map.

## 4.0.0 (April 2024)
1. Updated to be used with zworker.Work which requires a `work.Run` interface not `work.Do`. The difference been
   `work.Run` is executed once, and `zkafka` is responsible for continuously looping, whereas `work.Do` would be continually executed
   in a loop.
1. Renamed `zkafka.WithOnDoneWithContext` to `zkafka.WithOnDone` and removed original `zkafka.WithOnDone` option (which didn't provide a context.Context arg)
1. Updated `Writer` interface to include `WriteRaw` method. The concrete type has supported it for some time, but was waiting for a major version roll to update the interface.
1. Updated `zkafka.Message` headers to be a `map[string][]byte` instead of `map[string]interface{}`. This is closer to the transport representation and is more convenient and self documenting.
The interface{} type was a holdover from the original implementation and was not necessary.
1. Removed `ExtractHeaderKeys` (reduce surface area of package). Opinionated API (zillow specific) that now resides in zkafkacomproot
1. Added variadic arguments (`...zkafka.WriteOption`) to `kwriter.Write*` methods . This allows future customization in a noninvasive way. 
1. Removed `zcommon` dependency. Introduce hooks which can be used toward the same end
1. Changed interface{} -> any
1. Added lifecycle methods `PostRead`, `PreWrite` and `PostFanout`
1. Added `WithConsumerProvider` and `WithProducerProvider` which is useful for full e2e testing. 
1. Updated work to remove read messages that won't be worked, from the inwork count. Allows Faster shutdown

## 3.0.0 (October 2023)

1. Supports migration from Datadog [statsd](https://www.datadoghq.com/blog/statsd/) to [Panoptes](https://getpanoptes.io/).
2. Removes the `Metrics` interface and related options. Removes `NoopMetrics` struct. Rather than calling metrics classes directly, the user registers lifecycle hooks and calls the metric provider from the hooks. For example, [zkafkacomproot](https://gitlab.zgtools.net/devex/archetypes/gomods/zkafkacomproot) registers hooks that call the zmetric provider.
3. Removes the `RequestContextExtractor` interface. Instead, use the `PreProcessing` lifecycle hook to extract information from the request and add it to the context. The context returned from the `PreProcessing` hook is used for the rest of the request lifecycle.

## 2.0.0 (July 27th 2023)

1. Removes the dependency on [opentracing-go](https://github.com/opentracing/opentracing-go).
   Opentracing-go was a stale dependency that was no longer receiving updates. The library is now instrumented with [opentelemtry](https://github.com/open-telemetry/opentelemetry-go)
   a stable tracing library, that was written with backwards compatability in mind with opentracing-go.
2. Removed `WithTracer(opentracing.Tracer)`. Use `WithTracerProvider` and `WithTextMapPropagator` instead.

## 1.0.0 (August 2022)

Updated to account for update in zfmt which changes the values of some of the formatter factory
entry values.

To see further details on zmt update to V1. See migration guide [here](https://gitlab.zgtools.net/devex/archetypes/gomods/zfmt/-/blob/main/README.md#migration-guide)