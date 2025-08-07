package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"os"

	"github.com/IBM/sarama"
	"github.com/joho/godotenv"
	_ "github.com/lib/pq"
)

type PreparedOrder struct {
	ID     int    `json:"id"`
	Item   string `json:"item"`
	Amount int    `json:"amount"`
	Status string `json:"status"`
}

var db *sql.DB

func main() {
	initDB()
	// Kafka broker
	brokers := []string{"localhost:9092"}
	topic := "order_prepared"

	// Create Kafka consumer
	config := sarama.NewConfig()
	config.Consumer.Return.Errors = true

	master, err := sarama.NewConsumer(brokers, config)
	if err != nil {
		log.Fatalf("Error creating Kafka consumer: %v", err)
	}
	defer master.Close()

	// Listen to partition 0
	consumer, err := master.ConsumePartition(topic, 0, sarama.OffsetNewest)
	if err != nil {
		log.Fatalf("Error consuming Kafka topic: %v", err)
	}
	defer consumer.Close()

	fmt.Println(" Delivery service listening to", topic, "...")

	// Consume messages
	for {
		select {
		case err := <-consumer.Errors():
			fmt.Println("Error:", err)
		case msg := <-consumer.Messages():
			var order PreparedOrder
			if err := json.Unmarshal(msg.Value, &order); err != nil {
				fmt.Println("Error decoding JSON:", err)
				continue
			}

			if order.Status == "PREPARED" {
				fmt.Printf(" Delivering Order #%d (%s, %d qty)...\n", order.ID, order.Item, order.Amount)
				fmt.Println(" Order delivered successfully!")

				saveDeliveredOrder(order.ID, order.Item, order.Amount, "DELIVERED")

			} else {
				fmt.Printf(" Order #%d not ready for delivery. Current status: %s\n", order.ID, order.Status)
			}
		}
	}
}


func initDB() {
	var err error
	err = godotenv.Load()
	if err != nil {
		log.Fatal("Error loading .env file")
	}

	// Build connection string
	connStr := fmt.Sprintf(
		"host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		os.Getenv("DB_HOST"),
		os.Getenv("DB_PORT"),
		os.Getenv("DB_USER"),
		os.Getenv("DB_PASSWORD"),
		os.Getenv("DB_NAME"),
	)
	db, err = sql.Open("postgres", connStr)
	if err != nil {
		log.Fatal("Error connecting to database:", err)
	}

	if err = db.Ping(); err != nil {
		log.Fatal("Cannot reach database:", err)
	}

	fmt.Println(" Connected to PostgreSQL")
}

func saveDeliveredOrder(orderID int, item string, amount int, status string) {
	_, err := db.Exec(`INSERT INTO delivered_orders (order_id, item, amount, status, delivered_at) 
	                   VALUES ($1, $2, $3, $4, NOW())`,
		orderID, item, amount, status)
	if err != nil {
		log.Println(" Failed to save delivered order:", err)
	} else {
		fmt.Println(" Delivered order saved to database")
	}
}
