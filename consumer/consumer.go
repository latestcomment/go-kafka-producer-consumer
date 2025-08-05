package main

import (
	"encoding/json"
	"fmt"

	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/latestcomment/go-kafka-producer-consumer/model"
)

const (
	KafkaServer  = "localhost:9092"
	KafkaTopic   = "dev-topic"
	KafkaGroupId = "dev-group-1"
)

func main() {
	c, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": KafkaServer,
		"group.id":          KafkaGroupId,
		"auto.offset.reset": "earliest",
	})
	if err != nil {
		panic(err)
	}

	defer c.Close()

	topic := KafkaTopic
	c.SubscribeTopics([]string{topic}, nil)

	for {
		msg, err := c.ReadMessage(-1)
		if err == nil {
			var event model.Transaction
			err := json.Unmarshal(msg.Value, &event)
			if err != nil {
				fmt.Printf("Error decoding message: %v\n", err)
				continue
			}
			fmt.Printf("Received Order: %+v\n", event)
		} else {
			fmt.Printf("Error: %v\n", err)
		}
	}
}
