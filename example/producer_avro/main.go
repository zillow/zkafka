package main

import (
	"context"
	_ "embed"
	"log"
	"math/rand"
	"time"

	"github.com/zillow/zkafka/v3"
	"github.com/zillow/zkafka/zkafkasr"
)

//go:embed event.avsc
var eventSchema string

func main() {
	ctx := context.Background()
	// The schema registry marshaler is built up front, so a bad config (no URL, an invalid schema) fails here
	// rather than on the first write.
	marshaler, cleanupMarshaler, err := zkafkasr.NewAvroMarshaler(zkafkasr.Config{
		URL: "http://localhost:8081",
		Serialization: zkafkasr.SerializationConfig{
			// This likely isn't needed in production. A typical workflow involves registering
			// a schema a priori. But for the local example, to save this setup, the flag is set to true
			AutoRegisterSchemas: true,
			// When using avro schema registry, you must specify the schema. In this case,
			// the schema used to generate the golang type is used.
			Schema: eventSchema,
		},
	})
	if err != nil {
		log.Panic(err)
	}
	defer cleanupMarshaler()
	writer, err := zkafka.NewClient(zkafka.Config{
		BootstrapServers: []string{"localhost:29092"},
	}).Writer(ctx, zkafka.ProducerTopicConfig{
		ClientID:  "example",
		Topic:     "zkafka-example-topic",
		Marshaler: marshaler,
	})
	randomNames := []string{"stewy", "lydia", "asif", "mike", "justin"}
	if err != nil {
		log.Panic(err)
	}
	for {
		// The DummyEvent type is generated with confluent-avro-go's avrogen (see make gen). zkafkasr's avro
		// marshaler encodes with confluent-avro-go, which uses the avro tags on the generated struct
		// to properly connect the schema and struct
		event := DummyEvent{
			IntField:    rand.Intn(100),
			StringField: randomNames[rand.Intn(len(randomNames))],
		}

		resp, err := writer.Write(ctx, event)
		if err != nil {
			log.Panic(err)
		}
		log.Printf("resp: %+v\n", resp)
		time.Sleep(time.Second)
	}
}
