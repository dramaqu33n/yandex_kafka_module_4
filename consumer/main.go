package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

func main() {
	consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": "127.0.0.1:9094,127.0.0.1:9095,127.0.0.1:9096",
		"group.id":          "cdc-consumer-group",
		"auto.offset.reset": "earliest",
	})
	if err != nil {
		panic(err)
	}
	defer consumer.Close()

	topics := []string{
		"customers.public.users",
		"customers.public.orders",
	}

	if err := consumer.SubscribeTopics(topics, nil); err != nil {
		panic(err)
	}

	fmt.Println("Consumer started...")
	fmt.Println("Waiting for CDC events...")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigChan
		fmt.Println("\nShutting down...")
		cancel()
	}()
	run := true
	for run {
		select {
		case <-ctx.Done():
			run = false
		default:
			ev := consumer.Poll(100)
			if ev == nil {
				continue
			}

			switch e := ev.(type) {
			case *kafka.Message:
				fmt.Println("========================================")
				fmt.Printf("Topic: %s\n", *e.TopicPartition.Topic)
				fmt.Printf("Partition: %d\n", e.TopicPartition.Partition)
				fmt.Printf("Offset: %d\n", e.TopicPartition.Offset)
				fmt.Printf("Key: %s\n", string(e.Key))
				fmt.Printf("Value: %s\n", string(e.Value))
				fmt.Println("========================================")

			case kafka.Error:
				fmt.Printf("Error: %v\n", e)
				if e.Code() == kafka.ErrAllBrokersDown {
					run = false
				}

			default:
				fmt.Printf("Ignored event: %T\n", e)
			}
		}
	}

	fmt.Println("Closing consumer...")
	consumer.Close()
	fmt.Println("Done")
}
