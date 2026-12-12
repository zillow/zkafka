package fakezkafka

import (
	"context"

	"github.com/zillow/zkafka/v3"
)

var _ zkafka.Writer = (*Writer)(nil)

type Writer struct {
	config zkafka.ProducerTopicConfig
	cp     *ClientProvider
}

func (w *Writer) Write(ctx context.Context, value any, opts ...zkafka.WriteOption) (zkafka.Response, error) {
	return w.cp.write(ctx, nil, value, w.config, opts)
}

func (w *Writer) WriteKey(ctx context.Context, key string, value any, opts ...zkafka.WriteOption) (zkafka.Response, error) {
	return w.cp.write(ctx, &key, value, w.config, opts)
}

func (w *Writer) WriteRaw(ctx context.Context, key *string, value []byte, opts ...zkafka.WriteOption) (zkafka.Response, error) {
	return w.cp.writeRaw(ctx, key, value, w.config, opts)
}

func (w *Writer) Close() {}
