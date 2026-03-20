package main

import (
	"log"
	"mini-oj-kafka/internal/kafka"
	"mini-oj-kafka/internal/models"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

func main() {
	brokers := []string{"localhost:9092"}
	producer, err := kafka.NewProducer(brokers)
	if err != nil {
		log.Fatal("Failed to create producer: ", err)
	}

	defer producer.Close()

	r := gin.Default()
	r.POST("/submit", func(c *gin.Context) {
		var req struct {
			UserID   string `json:"user_id" binding:"required"`
			Language string `json:"language" binding:"required"`
			Code     string `json:"code" binding:"required"`
		}

		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid data format"})
			return
		}

		sub := models.Submission{
			ID:       uuid.New().String(),
			UserID:   req.UserID,
			Language: req.Language,
			Code:     req.Code,
			Status:   "PENDING",
		}

		err = producer.PublishSubmission("code-submissions", sub)
		if err != nil {
			log.Printf("Kafka error: %v", err)
			c.JSON(http.StatusInternalServerError, gin.H{"error": "System busy, please try again later"})
			return
		}

		c.JSON(http.StatusOK, gin.H{
			"message":       "Submission received successfully",
			"submission_id": sub.ID,
		})
	})
	
	log.Println("Server is running on http://localhost:8080")
	r.Run(":8080")
}
