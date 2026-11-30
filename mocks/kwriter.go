package mock_zkafka

//go:generate mockgen -source=kwriter.go -package mock_zkafka -mock_names writer=MockWriter -destination=./mock_writer.go

import (
	"context"

	"github.com/zillow/zkafka/v3"
)

var (
	_ writer        = (*zkafka.KWriter)(nil)
	_ zkafka.Writer = (writer)(nil)
)

type writer interface {
	Write(ctx context.Context, value any, opts ...func(*zkafka.WriteOption)) (zkafka.Response, error)
	WriteKey(ctx context.Context, key string, value any, opts ...func(*zkafka.WriteOption)) (zkafka.Response, error)
	WriteRaw(ctx context.Context, key *string, value []byte, opts ...func(*zkafka.WriteOption)) (zkafka.Response, error)
	Close()
}
