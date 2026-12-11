package zkafka

import (
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type confluentConsumerProvider func(configMap kafka.ConfigMap) (kafkaConsumer, error)

func newConfluentConsumer(configMap kafka.ConfigMap) (kafkaConsumer, error) {
	return kafka.NewConsumer(&configMap)
}

type confluentProducerProvider func(configMap kafka.ConfigMap) (kafkaProducer, error)

func newConfluentProducer(configMap kafka.ConfigMap) (kafkaProducer, error) {
	return kafka.NewProducer(&configMap)
}
