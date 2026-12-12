# fakezkafka

`import "github.com/zillow/zkafka/v3/fakezkafka"`

An in-memory `zkafka.ClientProvider` for tests. It is a cheap alternative to pointing a real `zkafka.Client` at
confluent-kafka-go's `kafka.NewMockCluster`: there is no broker and no ~3s consumer group join, so a test that writes
a message and runs a `zkafka.Work` over it finishes in milliseconds.

It's lower fidelity than `MockCluster` because it implements the `zkafka.Reader` and `zkafka.Writer` interfaces
rather than running zkafka's own reader and writer over a kafka client. Each topic is an ordered slice of messages,
which behaves most like a kafka topic with a single partition.

It ships with zkafka, but its API isn't covered by zkafka's compatibility guarantees and may change in any release.

## Usage

Readers and writers created from the same `ClientProvider` share topics and committed group offsets, so a test can
seed a topic, run a worker, and then assert on what was written and committed instead of on mock invocations.

```go
cp := fakezkafka.NewClientProvider()

w, _ := cp.Writer(ctx, zkafka.ProducerTopicConfig{ClientID: "test", Topic: "orders"})
_, _ = w.Write(ctx, Order{ID: "1"}, zkafka.WithHeaders(map[string]string{"source": "test"}))

work, _ := zkafka.NewWorkFactory(cp).Create(zkafka.ConsumerTopicConfig{
    ClientID:        "test",
    GroupID:         "orders-worker",
    Topic:           "orders",
    AdditionalProps: map[string]any{"auto.offset.reset": "earliest"},
}, processor)
go work.Run(ctx, nil)

require.Eventually(t, func() bool { return cp.GroupOffset(ctx, "orders", "orders-worker") == 1 }, 10*time.Second, time.Millisecond)
```

Besides `Reader`, `Writer` and `Close`, `ClientProvider` offers:

- `TopicMessages(ctx, topic)` and `MsgAtOffset(ctx, topic, offset)` return what was written to a topic.
- `GroupOffset(ctx, topic, groupID)` returns a group's committed offset (the offset after the last one marked done).
- `SetWriteError(ctx, topic, cb)` and `SetReadError(ctx, topic, cb)` inject errors. A non-nil error from `cb`
  fails the write or read; set `cb` to nil to clear it.

## Fidelity limitations

What it doesn't simulate:

- **Partitions.** Every topic has the single partition 0. Keys don't affect placement, and `Assignments` reports
  partition 0 of each subscribed topic.
- **Consumer groups.** `Reader` returns the existing open reader for a group, so two works in one group share it
  rather than splitting partitions. There is no rebalancing.
- **Commit ordering.** `Message.Done` commits that message's offset + 1 straight away, if it's past the current
  commit. A real zkafka reader commits only once every earlier message is done, so out-of-order completion can commit
  past an unfinished message here, but not against kafka.
- **The broker.** Topics are created on first use. There is no connection setup, latency, transport error, message
  size limit or delivery timeout. The only errors come from `SetWriteError`, `SetReadError` and marshaling.
- **Writer options.** `WriterOption` is ignored, so `WriterSettings.Marshaler`, `DisableTracePropagation`, and the
  writer's lifecycle hooks and spans have no effect.
- **Per-config instances.** `Writer` returns the first writer created for a topic, whatever config later calls pass,
  and that first config's `Marshaler` / `Marshal` encodes every write.
- **Decoding outside a reader.** As with zkafka, topics store the encoded bytes, and a message from `Reader.Read`
  decodes with the reader's settings: `ReaderOption`s over the topic config, then `Unmarshal` over `Marshaler` over
  JSON. Because a group shares one reader, the first reader's settings apply to the whole group. Messages from
  `TopicMessages` and `MsgAtOffset` have no reader, so they decode with the writer config's `Marshaler` (nil means
  JSON).
- **Offset reset.** `auto.offset.reset` of `earliest`, `smallest` or `beginning` starts a new group at offset 0.
  Anything else, including unset, starts at the end of the topic.
- **Read timing.** A read of an empty topic sleeps for `ReadTimeoutMillis` (default 100ms) without watching the
  context. A reader that subscribes to several topics reads them in turn, one per `Read`. Reading from a closed
  reader still returns messages.
- **Headers.** Values are stored as strings. Trace context and baggage are always injected with a W3C propagator,
  replacing a `WithHeaders` header with the same key, whatever propagator the work factory uses.

When a test depends on any of these, use `kafka.NewMockCluster` or a real broker instead.
