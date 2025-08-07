package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"time"

	"github.com/IBM/sarama"
	"github.com/joho/godotenv"

	_ "github.com/lib/pq"
)

type Order struct {
	ID     int    `json:"id"`
	Item   string `json:"item"`
	Amount int    `json:"amount"`
}

type PaymentEvent struct {
	OrderID int    `json:"order_id"`
	Status  string `json:"status"`
}

var db *sql.DB


func main() {

	initDB()

	brokers := []string{"localhost:9092"}
	topic := "order_created"
	consumer, err := connectConsumer(brokers, topic)
	

	if err != nil {
		log.Fatal("error while creating kafka consumer", err)
	}
	defer consumer.Close()

	producer , err := connectProducer(brokers)
	if err != nil {
		log.Fatal("error while creating kafka producer", err)
	}
	defer producer.Close()

	
	fmt.Println("Payment service listening to order_created event")

	for msg := range consumer.Messages() {
		var order Order
		if err := json.Unmarshal(msg.Value, &order); err != nil {
			log.Fatal("error while unmarshaling", err)
		}


		// simulate payment
		time.Sleep(1 * time.Second)
		status := "SUCCESS"
		if rand.Intn(2) == 0 {  // Random fail
			status = "FAILED"
		}

		fmt.Printf("Payment Proccesed for order #%d: %s\n", order.ID, status)

		savePayment(order.ID, status)

		paymentEvent := PaymentEvent{
			OrderID: order.ID,
			Status: status,
		}
		bytemsg, _ := json.Marshal(paymentEvent)
		producer.Input() <- &sarama.ProducerMessage{
			Topic: "payment_processed",
			Value: sarama.ByteEncoder(bytemsg),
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

	fmt.Println("✅ Connected to PostgreSQL")
}

func savePayment(orderID int, status string) {
	_, err := db.Exec(`INSERT INTO payments (order_id, status, created_at) VALUES ($1, $2, NOW())`,
		orderID, status)
	if err != nil {
		log.Println(" Failed to save payment:", err)
	} else {
		fmt.Println(" Payment saved to database")
	}
}

func connectConsumer(brokers []string, topic string) (sarama.PartitionConsumer, error) {

	config := sarama.NewConfig()
	config.Consumer.Return.Errors = true
	master, err :=  sarama.NewConsumer(brokers, config)
	if err != nil {
		return nil, err
	}

	return  master.ConsumePartition(topic,0,sarama.OffsetNewest)
}

func connectProducer(brokers []string) (sarama.AsyncProducer, error) {

	config := sarama.NewConfig()
	config.Producer.Return.Successes = false
	
	return sarama.NewAsyncProducer(brokers, config)
}