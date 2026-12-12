# zkafka

[![License](https://img.shields.io/github/license/zillow/zkafka)](https://github.com/zillow/zkafka/blob/main/LICENSE)
[![GitHub Actions](https://github.com/zillow/zkafka/actions/workflows/go.yml/badge.svg)](https://github.com/zillow/zkafka/actions/workflows/go.yml)
[![Codecov](https://codecov.io/gh/zillow/zkafka/branch/main/graph/badge.svg?token=STRT8T67YP)](https://codecov.io/gh/zillow/zkafka)
[![Go Report Card](https://goreportcard.com/badge/github.com/zillow/zkafka)](https://goreportcard.com/report/github.com/zillow/zkafka)

## Install

`go get -u github.com/zillow/zkafka/v3`

Upgrading from v2? See the [Migration Guide](#migration-guide) below and the full details in [changelog.md](changelog.md).

## About

`zkafka` is built to simplify message processing in Kafka. This library aims to minimize boilerplate code, allowing the developer to focus on writing the business logic for each Kafka message. `zkafka` takes care of various responsibilities, including:

1. Reading from the worker's configured topics
2. Managing message offsets reliably - Kafka offset management can be complex, but `zkafka` handles it. Developers only need to write code to process a single message and indicate whether or not it encountered an error.
3. Distributing messages to virtual partitions (details will be explained later)
4. Implementing dead lettering for failed messages
5. Providing inspectable and customizable behavior through lifecycle functions (Callbacks) - Developers can add metrics or logging at specific points in the message processing lifecycle.

`zkafka` provides stateless message processing semantics ( sometimes, called lambda message processing).
This is a churched-up way of saying, "You write code which executes on each message individually (without knowledge of other messages)".
It is purpose-built with this type of usage in mind. Additionally, the worker implementation guarantees at least once processing (Details of how that's achieved are shown in the [Commit Strategy](#commit-strategy) section)

**NOTE**: 
`zkafka` is  built on top of [confluent-kafka-go](https://github.com/confluentinc/confluent-kafka-go)
which is a CGO module. Therefore, so is `zkafka`. When building with `zkafka`, make sure to set CGO_ENABLED=1.

### Features

The following subsections detail some useful features. To make the following sections more accessible, there are runnable examples in `./examples` directory.
The best way to learn is to experiment with the examples. Dive in!

#### Stateless Message Processing

`zkafka` makes stateless message processing easy. All you have to do is write a concrete `processor` implementation and wire it up (shown below).

```go 
type processor interface {
    Process(ctx context.Context, message *zkafka.Message) error
}
```
If you want to skip ahead and see a working processor check out the examples. Specifically `example/worker/main.go`.

The anatomy of that example is described here:

A `zkafka.Client` needs to be created which can connect to the kafka broker. Typically, authentication
information must also be specified at this point (today that would include username/password).

```go 
    client := zkafka.NewClient(zkafka.Config{ BootstrapServers: []string{"localhost:29092"} })
```

Next, this client should be passed to create a `zkafka.WorkFactory` instance.
The factory design, used by this library, adds a little boilerplate but allows default policies to be injected and
proliferated to all instantiated work instances. We find that useful at zillow for transparently injecting the nuts and bolts
of components that are necessary for our solutions to cross-cutting concerns (typically those revolving around telemetry)

```go 
    wf := zkafka.NewWorkFactory(client)
```

Next we create the work instance. This is finally where the dots are beginning to connect.
`zkafka.Work` objects are responsible for continually polling topics (the set of whom is specified in the config object) they've been instructed
to listen to, and execute specified code (defined in the user-controlled `processor` and `lifecycle` functions (not shown here))
```go 
   topicConfig := zkafka.TopicConfig{Topic: "my-topic", GroupdID: "mygroup", ClientID: "myclient"}
   // this implements the interface specified above and will be executed for each read message
   processor := &Processor{}
   work, err := wf.Create(topicConfig, processor)
   if err != nil {
      return err
   }
```

All that's left now is to kick off the run loop (this will connect to the Kafka broker, create a Kafka consumer group, undergo consumer group assignments, and after the assignment begins polling for messages).
The run loop executes a single reader (Kafka consumer) which reads messages and then fans those messages out to N processors (sized by the virtual partition pool size. Described later).
It's a processing pipeline with a reader at the front, and processors at the back.

The run loop takes two arguments, both responsible for signaling that the run loop should exit.

1. `context.Context` object. When this object is canceled, the internal
   work loop will begin to abruptly shut down. This involves exiting the reader loop and processor loops immediately.

2. signal channel. This channel should be `closed`, and tells zkafka to begin a graceful shutdown.
   Graceful shutdown means the reader stops reading new messages, and the processors attempt to finish their in-flight work.

At Zillow, we deploy to a kubernetes cluster, and use a strategy that uses both
mechanisms. When k8s indicates shutdown is imminent, we close the `shutdown` channel. Graceful
shutdown is time-boxed, and if the deadline is reached, the outer `context` object
is canceled signaling a more aggressive teardown. The below example passes in a nil shutdown signal (which is valid).
That's done for brevity in the readme, production use cases should take advantage (see examples).

```go 
   err = w.Run(context.Background(), nil)
```

#### Hyper Scalability

`zkafka.Work` supports a concept called `virtual partitions`. This extends
the Kafka `partition` concept. Message ordering is guaranteed within a Kafka partition,
and the same holds true for a `virtual partition`. Every `zkafka.Work` object manages a pool
of goroutines called processors (1 by default and controlled by the `zkafka.WithSpeedup(n uint)` option).
Each processor reads from a goroutine channel called a `virtual partition`.
When a message is read by the reader, it is assigned to one of the virtual partitions based on `hash(message.Key) % virtual partition count`.
This follows the same mechanism used by Kafka. With this strategy, a message with the same key will be assigned
to the same virtual partition.

This allows for another layer of scalability. To increase throughput and maintain the same
message ordering guarantees, there is no longer a need to increase the Kafka partition count (which can be operationally challenging).
Instead, you can use `zkafka.WithSpeedup()` to increase the virtual partition count.

```shell
// sets up Kafka broker locally
make setup;
// terminal 1. Starts producing messages. To juice up the production rate, remove the time.Sleep() in the producer and turn acks off.
make example-producer
// terminal 2. Starts a worker with speedup=5. 
make example-worker
```

#### Configurable Dead Letter Topics

A `zkafka.Work` instance can be configured to write to a Dead Letter Topic (DLT) when message processing fails.
This can be controlled by setting `DeadLetterTopicConfig` on `zkafka.ConsumerTopicConfig` (which seeds
`WorkSettings.DeadLetter` before caller `WorkOption`s run), or by setting `WorkSettings.DeadLetter` directly in a
`WorkOption`. Minimally, the topic name of the dead letter topic must be specified (when specified via configuration,
no clientID need be specified, as the encompassing consumer topic config's client id will be used).

```go 
     zkafka.ConsumerTopicConfig{
        ...
       // When DeadLetterTopicConfig is specified a dead letter topic will be configured and written to
       // when a processing error occurs.
       DeadLetterTopicConfig: &zkafka.ProducerTopicConfig{
          Topic:    "zkafka-example-deadletter-topic",
       },
    }
```

The above will be written to `zkafka-example-deadletter-topic` in the case of a processing error.


The above-returned error will skip writing to the DLT.

To execute a local example of the following pattern:

```shell
// sets up kafka broker locally
make setup;
// terminal 1. Starts producing messages (1 per second)
make example-producer
// terminal 2. Starts a worker which fails processing and writes to a DLT. Log statements show when messaages
// are written to a DLT
make example-deadletter-worker
```

The returned processor error determines whether a message is written to a dead letter topic. In some situations,
you might not want to route an error to a DLT. An example might be malformed data.

You have control over this behavior by way of the `zkafka.ProcessError`.

```go 
    return zkafka.ProcessError{
       Err:                 err,
       DisableDLTWrite:     true,
    }
```
#### Process Delay Workers

Process Delay Workers can be an important piece of an automated retry policy. A simple example of this would be
2 workers daisy-chained together as follows:

```go 
     workerConfig1 := zkafka.ConsumerTopicConfig{
       ClientID: "svc1",
       GroupID: "grp1",
        Topic: "topicA",
       // When DeadLetterTopicConfig is specified a dead letter topic will be configured and written to
       // when a processing error occurs.
       DeadLetterTopicConfig: &zkafka.ProducerTopicConfig{
          Topic:    "topicB",
       },
    }

    workerConfig2 := zkafka.ConsumerTopicConfig{
      ClientID: "svc1",
      GroupID: "grp1",
      Topic: "topicB",
      // When DeadLetterTopicConfig is specified a dead letter topic will be configured and written to
      // when a processing error occurs.
      DeadLetterTopicConfig: &zkafka.ProducerTopicConfig{
         Topic:    "topicC",
      },
    }
```

Messages processed by the above worker configuration would:

1.  Worker1 read from `topicA`
2. If message processing fails, write to `topicB` via the DLT configuration
3. Worker2 read from `topicB`
4. If message processing fails, write to `topicC` via the DLT configuration

This creates a retry pipeline. The issue is that worker2, ideally would process on a delay (giving whatever transient error is occurring a chance to resolve).
Luckily, `zkafka` supports such a pattern. By specifying `ProcessDelayMillis` in the config, a worker is created which will delay processing of
a read message until at least the delay duration has been waited.

```go 
    topicConfig := zkafka.ConsumerTopicConfig{
        ... 
       // This value instructs the kafka worker to inspect the message timestamp, and not call the processor call back until
       // at least the process delay duration has passed
       ProcessDelayMillis: &processDelayMillis,
    }
```

The time awaited by the worker varies. If the message is very old (maybe the worker had been stopped previously),
then the worker will detect that the time passed since the message was written > delay. In such a case, it won't delay any further.

To execute a local example of the following pattern:

```shell
// sets up kafka broker locally
make setup;
// terminal 1. Starts producing messages (1 per second)
make example-producer
// terminal 2. Starts delay processor. Prints out the duration since msg.Timestamp. 
// How long the delay is between when the message was written and when the process callback is executed.
make example-delay-worker
```

### Commit Strategy:

A `zkafka.Work`er commit strategy allows for at least once message processing.

There are two quick definitions important to the understanding of the commit strategy:

1. **Commit** - involves communicating with kafka broker and durably persisting offsets on a kafka broker.
2. **Store** - is the action of updating a local store of message offsets which will be persisted during the commit
   action

The `zkafka.Work` instance will store message offsets as message processing concludes. Because the worker manages
storing commits the library sets `enable.auto.offset.store`=false. Additionally, the library offloads actually committing messages
to a background process managed by `librdkafka` (The frequency at which commits are communicated to the broker is controlled by `auto.commit.interval.ms`, default=5s).
Additionally, during rebalance events, explicit commits are executed.

This strategy is based off of [Kafka Docs - Offset Management](https://docs.confluent.io/platform/current/clients/consumer.html#offset-management)
where a strategy of asynchronous/synchronous commits is suggested to reduce duplicate messages.

The above results in the following algorithm:


1. Before message processing is started, an internal heap structure is used to track in-flight messages.
2. After message processing concludes, a heap structure managed by `zkafka` marks the message as complete (regardless of whether processing errored or not).
3. The inflight heap and the work completed heap are compared. Since offsets increase incrementally (by 1), it can be determined whether message processing
   finished out of order. If the inflight heap's lowest offset is the same as the completed, then that message is safe to be **Stored**. This can be done repetitively
   until the inflight heap is empty, or inflight messages haven't yet been marked as complete.

The remaining steps are implicitly handled by `librdkafka`
1. *Commit* messages whose offsets have been stored at configurable intervals (`auto.commit.interval.ms`)
2. *Commit* messages whose offsets have been stored when partitions are revoked
   (this is implicitly handled by `librdkafka`. To see this add debug=cgrp in ConsumerTopicConfig, and there'll be COMMIT logs after a rebalance.
   If doing this experience, set the `auto.commit.interval.ms` to a large value to avoid confusion between the rebalance commit)
3. *Commit* messages whose offsets have been stored on close of reader
   (this is implicitly handled by `librdkafka`. To see this add debug=cgrp in ConsumerTopicConfig, and there'll be COMMIT logs after the client is closed, but before the client is destroyed)

Errors returned on processing are still stored. This avoids issues due to poison pill messages (messages that will
never be able to be processed without error)
as well as transient errors blocking future message processing. Use dead lettering to sequester these failed messages or Use `WithOnDone()` option to register callback for
special processing of these messages.


### Marshalers

Every reader and writer owns a `zkafka.Marshaler`, which converts between Go values and the bytes of the Kafka
message value. It is set in code through the `Marshaler` field of `ProducerTopicConfig` / `ConsumerTopicConfig`.
When the field is nil, `zkafka` uses a built-in `encoding/json/v2` formatter.

A `Marshaler` receives the topic with each value, which schema registry marshalers need. Most formatters don't,
and implement the simpler `zkafka.Formatter` instead:

```go
Marshal(v any) ([]byte, error)
Unmarshal(data []byte, v any) error
```

`zkafka.FromFormatter` adapts a `Formatter` to a `Marshaler`. The formatters in [zfmt](https://github.com/zillow/zfmt)
(`zfmtjson`, `zfmtproto`, `zfmtavro`, `zfmtbytes`) are all formatters, as is anything you write with those two methods:

```go
import "github.com/zillow/zfmt/zfmtproto"

pcfg := zkafka.ProducerTopicConfig{
   ClientID:  "myclientid",
   Topic:     "mytopic",
   Marshaler: zkafka.FromFormatter(zfmtproto.RawFormatter{}),
}
```

For one-direction or ad-hoc serialization, `ProducerTopicConfig.Marshal` (`func(v any) ([]byte, error)`) and
`ConsumerTopicConfig.Unmarshal` (`func(data []byte, v any) error`) override `Marshaler` when set. The resolution
order is `callback > Marshaler > JSON`, and `zfmt` method values satisfy them directly:

```go
f := zfmtproto.RawFormatter{}
ccfg := zkafka.ConsumerTopicConfig{
   ClientID:  "myclientid",
   GroupID:   "mygroup",
   Topic:     "mytopic",
   Unmarshal: f.Unmarshal,
}
```

To override for a single reader or writer call, pass a `ReaderOption` (`func(*zkafka.ReaderSettings)`) or
`WriterOption` (`func(*zkafka.WriterSettings)`).

The `zkafka` module itself imports no serialization library beyond `encoding/json/v2`, so a service that only sends
JSON doesn't link protobuf or avro. Schema registry support lives in the separate `github.com/zillow/zkafka/zkafkasr`
module, which pulls those in only for services that depend on it.

#### Schema Registry Support

Module `github.com/zillow/zkafka/zkafkasr` provides marshalers that speak to Confluent schema registry,
prefixing each payload with the registered schema ID: `zkafkasr.NewAvroMarshaler`, `zkafkasr.NewProtoMarshaler`
and `zkafkasr.NewJSONMarshaler`. Each takes a `zkafkasr.Config` and returns an error for an invalid one, such as a
missing URL or an avro schema that doesn't parse, so misconfiguration surfaces at startup. Each also returns a cleanup
func that closes the marshaler's serializer and deserializer; call it at teardown. The `(value, cleanup, error)` shape
matches what wire expects from a provider:

```go
import "github.com/zillow/zkafka/zkafkasr"

marshaler, cleanup, err := zkafkasr.NewAvroMarshaler(zkafkasr.Config{
   URL:             "http://localhost:8081",
   Deserialization: zkafkasr.DeserializationConfig{Schema: eventSchema},
})
if err != nil {
   return err
}
defer cleanup()
ccfg := zkafka.ConsumerTopicConfig{
   ClientID:  "myclientid",
   GroupID:   "mygroup",
   Topic:     "mytopic",
   Marshaler: marshaler,
}
```

When `Config.Client` is nil, `zkafkasr` shares one `schemaregistry.Client` (and its schema/ID caches) per `URL`
across marshalers. Set `Config.Client` to supply your own client instance (for example with custom auth or TLS).
Cleanup never closes the schema registry client, whether shared or your own.

The avro marshaler writes with `Serialization.Schema` and reads into `Deserialization.Schema`, resolving each
message's writer schema against it so compatible schema evolution works. It encodes with
[confluent-avro-go](https://github.com/confluentinc/confluent-avro-go), so Go types should carry `avro` struct
tags; types generated by its `avrogen` work best. The protobuf and JSON schema marshalers derive the schema from the
Go type and ignore the `Schema` fields.

`example/producer_avro` and `example/worker_avro` demonstrate the full configuration.

### Testing

`zkafka.Message` has public fields, so tests build messages directly. `Decode` uses the message's `Marshaler`, or
JSON when it is nil, and `Done` calls `DoneFunc` when it is set:

```go
msg := &zkafka.Message{
   Key:   new("order-1"),
   Topic: "orders",
   Value: []byte(`{"id":"order-1"}`),
}
```

`zkafka.FakeClient` implements `ClientProvider` around your own `Reader` and `Writer`, for use with a work factory.
`Writer` implementations, such as an in-memory fake, can read the options a caller passed with
`zkafka.NewWriteSettings(opts...)`, whose fields (for example `Headers`) are exported.

For tests that run a `Work` end to end, [fakezkafka](fakezkafka/README.md) (`github.com/zillow/zkafka/v3/fakezkafka`)
is an in-memory `ClientProvider` that backs each topic with an ordered slice, like a single-partition topic. It's cheaper
but lower fidelity than a real `Client` pointed at confluent-kafka-go's `kafka.NewMockCluster`; its README lists what it
doesn't simulate.

### Consumer/Producer Configuration

See for description of configuration options and their defaults:

1. [Librdkafka Configuration](https://github.com/edenhill/librdkafka/blob/master/CONFIGURATION.md)
2. [Consumer Configuration](https://docs.confluent.io/platform/current/installation/configuration/consumer-configs.html)
3. [Producer Configurations](https://docs.confluent.io/platform/current/installation/configuration/producer-configs.html)

These are primarily specified through the TopicConfig structs (`ProducerTopicConfig` and `ConsumerTopicConfig`).
TopicConfigs includes strongly typed fields that translate
to librdconfig values. To see translation see `config.go`. An escape hatch is provided for ad hoc config properties via
the AdditionalProperties map. Here config values that don't have a strongly typed version in TopicConfig may be
specified. Not all specified config values will work (for example `enable.auto.commit=false` would not work with this
client because that value is explicitly set to true after reading of the AdditionalProperties map).

```go
deliveryTimeoutMS := 100
enableIdempotence := false
requiredAcks := "0"

pcfg := ProducerTopicConfig{
   ClientID:            "myclientid",
   Topic: "mytopic",
   DeliveryTimeoutMs:   &deliveryTimeoutMS,
   EnableIdempotence:   &enableIdempotence,
   RequestRequiredAcks: &requiredAcks,
   AdditionalProps: map[string]any{
      "linger.ms":               float64(5),
   },
}

ccfg := ConsumerTopicConfig{
   ClientID: "myclientid2",
   GroupID:  "mygroup",
   Topic: "mytopic",
   AdditionalProps: map[string]any{
      "auto.commit.interval.ms": float32(20),
   },
}
```

### Migration Guide

#### V2 to V3

1. **Module path & Go version:** Update imports from `github.com/zillow/zkafka/v2` to `github.com/zillow/zkafka/v3` (requires Go 1.27).
2. **Marshalers & config files:** `Formatter`, `SchemaRegistry`, and `SchemaID` fields were removed from `ConsumerTopicConfig` and `ProducerTopicConfig`. Set `Marshaler` (via `zkafka.FromFormatter(...)` or `zkafkasr.New*Marshaler(...)`) or the per-direction `Marshal` / `Unmarshal` callbacks in code. Remove legacy `Formatter` / `SchemaRegistry` / `SchemaID` keys from JSON/YAML topic config files—Go's `encoding/json` ignores unknown fields by default, so leaving them behind would silently fall back to the default JSON marshaler.
3. **Schema registry:** Move schema registry imports to `github.com/zillow/zkafka/zkafkasr` (`NewAvroMarshaler`, `NewProtoMarshaler`, `NewJSONMarshaler`).
4. **Options & work creation:**
   - Option types are now `func(*<Scope>Settings)` over exported settings structs (`ClientOption`, `ReaderOption`, `WriterOption`, `WriteOption`, `WorkFactoryOption`, `WorkOption`).
   - `WorkFactory.Create` and `WorkFactory.CreateWithFunc` now return `(*Work, error)` so invalid settings (such as dead-letter topic config) fail at construction time.
   - `WorkSettings.Speedup`, `WithSpeedup`, and `WorkSettings.CircuitBreakAfter` now use `uint`.
   - `LifecyclePostReadMeta.Message`, `LifecyclePostReadImmediateMeta.Message`, and `LifecyclePreProcessingMeta.Message` were renamed to `Msg`.
5. **Messages & writes:** `Message.Key` is `*string`, `Message.Value` / `Marshaler` / `DoneFunc` are exported fields, and `Write*` methods take `...WriteOption` (inspectable via `NewWriteSettings`).

See [changelog.md](changelog.md) for the complete v2 → v3 mapping table and release notes.
