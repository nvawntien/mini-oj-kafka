package kafka

import (
	"encoding/json"
	"fmt"
	"log"
	"mini-oj-kafka/internal/models"
	"time"

	"github.com/IBM/sarama"
)

type JudgeWorker struct {
	WorkerID string
}

func NewJudgeWorker(workerID string) sarama.ConsumerGroupHandler {
	return &JudgeWorker{WorkerID: workerID}
}

func (w *JudgeWorker) Setup(sarama.ConsumerGroupSession) error {
	fmt.Printf("Worker %s is setting up...\n", w.WorkerID)
	return nil
}

func (w *JudgeWorker) Cleanup(sarama.ConsumerGroupSession) error {
	fmt.Printf("Worker %s is cleaning up...\n", w.WorkerID)
	return nil
}

func (w *JudgeWorker) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		var sub models.Submission
		err := json.Unmarshal(msg.Value, &sub)
		if err != nil {
			log.Printf("Worker %s failed to unmarshal message: %v\n", w.WorkerID, err)
			continue
		}

		fmt.Printf("Worker %s received message: %s\n", w.WorkerID, string(msg.Value))
		// Simulate grading time (compilation, test case execution, etc.)
		time.Sleep(2 * time.Second)

		result := "ACCEPTED"
		if sub.Code == "error" {
			result = "WRONG_ANSWER"
		}
		fmt.Printf("Worker %s finished grading submission %s: %s\n", w.WorkerID, sub.ID, result)

		// Mark the message as processed
		sess.MarkMessage(msg, "")
	}
	return nil
}
