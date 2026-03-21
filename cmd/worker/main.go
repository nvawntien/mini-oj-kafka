package main

import (
	"context"
	"log"
	"mini-oj-kafka/internal/kafka"
	"os"
	"os/signal"
	"syscall"

	"github.com/IBM/sarama"
)

func main() {
	config := sarama.NewConfig()

	config.Consumer.Offsets.Initial = sarama.OffsetOldest

	brokers := []string{"localhost:9092"}
	groupID := "oj-judge-group"

	client, err := sarama.NewConsumerGroup(brokers, groupID, config)
	if err != nil {
		log.Fatal("Error creating consumer group client: ", err)
	}
	defer client.Close()

	worker := kafka.NewJudgeWorker("worker-1")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	log.Println("Worker is starting...")

	go func() {
		for {
			if err := client.Consume(ctx, []string{"code-submissions"}, worker); err != nil {
				log.Fatal("Error from consumer: ", err)
			}

			if ctx.Err() != nil {
				return
			}
		}
	}()
	//  Listen for the shutdown signal (Ctrl+C) from the operating system.
	sigterm := make(chan os.Signal, 1)
	signal.Notify(sigterm, syscall.SIGINT, syscall.SIGTERM)
	<-sigterm

	log.Println("Worker is shutting down...")
}
