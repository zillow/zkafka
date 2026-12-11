package zkafka

import (
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type confluentConsumerProvider func(configMap kafka.ConfigMap) (kafkaConsumer, error)

type defaultConfluentConsumerProvider struct {
}

func (p defaultConfluentConsumerProvider) NewConsumer(configMap kafka.ConfigMap) (kafkaConsumer, error) {
	return kafka.NewConsumer(&configMap)
}

type confluentProducerProvider func(configMap kafka.ConfigMap) (kafkaProducer, error)

type defaultConfluentProducerProvider struct {
}

func (p defaultConfluentProducerProvider) NewProducer(configMap kafka.ConfigMap) (kafkaProducer, error) {
	return kafka.NewProducer(&configMap)
}
