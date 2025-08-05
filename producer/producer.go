package main

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"sync"

	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/google/uuid"
	"github.com/latestcomment/go-kafka-producer-consumer/model"
)

const (
	KafkaServer = "localhost:9092"
	KafkaTopic  = "dev-topic"
)

func GenerateEventData() model.Transaction {
	return model.Transaction{
		TransactionId:     uuid.New().String(),
		Channel:           "VA",
		TransactionAmount: float64(10000 + rand.Intn(5000)), // 10000 to 14999
		UserId:            uuid.New().String(),
	}
}

func SendEventData(wg *sync.WaitGroup, p *kafka.Producer, topic string, event model.Transaction) {
	go func() {
		defer wg.Done()
		value, err := json.Marshal(event)
		if err != nil {
			fmt.Println("Marshal error:", err)
			return
		}
		err = p.Produce(&kafka.Message{
			TopicPartition: kafka.TopicPartition{
				Topic:     &topic,
				Partition: kafka.PartitionAny,
			},
			Value: value,
		}, nil)
		if err != nil {
			fmt.Println("Produce error:", err)
		} else {
			fmt.Println("Message sent")
		}
	}()
}

func main() {
	p, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": KafkaServer,
	})

	if err != nil {
		fmt.Printf("Failed to create producer: %s\n", err)
		panic(err)
	}
	defer p.Close()

	topic := KafkaTopic
	numMessages := 5
	var wg sync.WaitGroup

	for i := 0; i < numMessages; i++ {
		event := GenerateEventData()

		wg.Add(1)
		SendEventData(&wg, p, topic, event)
	}

	wg.Wait()

	p.Flush(5000)
}
