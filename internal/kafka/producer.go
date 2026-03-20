package kafka

import (
	"encoding/json"
	"fmt"
	"mini-oj-kafka/internal/models"

	"github.com/IBM/sarama"
)

type Producer struct {
	sync sarama.SyncProducer
}

func NewProducer(brokers []string) (*Producer, error) {
	config := sarama.NewConfig()
	// Set the producer to wait for all in-sync replicas to acknowledge the message
	// This ensures that the message is not considered successfully sent until it has been replicated to all in-sync replicas
	config.Producer.RequiredAcks = sarama.WaitForAll
	// Set the producer to retry sending messages up to 5 times if it encounters an error
	// This helps to ensure that transient errors do not cause message loss
	config.Producer.Retry.Max = 5

	// Set the producer to return successes on the Successes channel
	// This allows the producer to confirm that messages have been successfully sent
	// If use SyncProducer, we must set this to true to receive success notifications
	config.Producer.Return.Successes = true

	p, err := sarama.NewSyncProducer(brokers, config)
	if err != nil {
		return nil, fmt.Errorf("Can not init kafka producer: %w", err)
	}
	return &Producer{sync: p}, nil
}

// PublishSubmission is responsible for packaging the Struct into Bytes and sending them.
func (p *Producer) PublishSubmission(topic string, sub models.Submission) error {
	bytes, err := json.Marshal(sub)
	if err != nil {
		return fmt.Errorf("Can not marshal submission: %w", err)
	}

	msg := &sarama.ProducerMessage{
		Topic: topic,
		// Use userId as the key to ensure that all submissions from the same user go to the same partition
		// In Kafka, messages with the same key will always be pushed into the same partition.
		// This ensures that if a user submits 3 assignments in a row, the grading order will remain the same
		Key: sarama.StringEncoder(sub.UserID),
		Value: sarama.ByteEncoder(bytes),
	}
	// Send a message and receive the result (Which partition contains it, and what offset position it is)
	partision, offset, err := p.sync.SendMessage(msg)
	if err != nil {
		return fmt.Errorf("Can not send message: %w", err)
	}

	fmt.Printf("Message is stored in topic(%s)/partition(%d)/offset(%d)\n", topic, partision, offset)
	return nil
}

// Close is used to clean up connections when shutting down the server.
func (p *Producer) Close() error {
	return p.sync.Close()
}