package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/joho/godotenv"

	"github.com/IBM/sarama"
	_ "github.com/lib/pq"
)

type PaymentEvent struct {
	OrderID int    `json:"order_id"`
	Status  string `json:"status"`
}

type OrderPreparedEvent struct {
	OrderID int `json:"order_id"`
	Status  string `json:"status"`
}

var db *sql.DB

func main() {

	initDB()

	brokers := []string{"localhost:9092"}
	topic := "payment_processed"

	consumer, err := connectConsumer(brokers, topic)
	if err != nil {
		log.Fatal("error when creating kafka consumer", err)

	}
    defer consumer.Close()

	producer, err := connectProducer(brokers)
	if err != nil {
		log.Fatal("error when creating kafka producer", err)
	}
	defer producer.Close()

	
	fmt.Printf("Kitchen service listening to payment_processed event...")

	for msg := range consumer.Messages(){
		var pay PaymentEvent
		if err := json.Unmarshal(msg.Value, &pay); err != nil {
			log.Fatal("error while unmarshaling", err)
			continue
		}

		if pay.Status != "SUCCESS" {
			fmt.Printf("Skipping order #%d - payment FAILED\n", pay.OrderID)
			continue
		}

		fmt.Printf("Cooking order #%d...\n", pay.OrderID)
		time.Sleep(1 * time.Second)
		fmt.Println("Order cooked:", pay.OrderID)

		savePreparedOrder(pay.OrderID, "PREPARED")


		// publish order_prepared
		event := OrderPreparedEvent{
			OrderID: pay.OrderID,
			Status: "PREPARED",
		}
		bytmsg, _ := json.Marshal(event)
		producer.Input() <- &sarama.ProducerMessage{
			Topic: "order_prepared",
			Value: sarama.ByteEncoder(bytmsg),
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

func savePreparedOrder(orderID int, status string) {
	_, err := db.Exec(`INSERT INTO prepared_orders (order_id, status, prepared_at) VALUES ($1, $2, NOW())`,
		orderID, status)
	if err != nil {
		log.Println(" Failed to save prepared order:", err)
	} else {
		fmt.Println(" Prepared order saved to database")
	}
}


func connectConsumer(brokers []string, topic string) (sarama.PartitionConsumer, error) {
	config := sarama.NewConfig()
	config.Consumer.Return.Errors = true

	master, err := sarama.NewConsumer(brokers, config)

	if err != nil {
		return nil, err
	}

	return master.ConsumePartition(topic,0, sarama.OffsetNewest)
}


func connectProducer(brokers []string) (sarama.AsyncProducer, error) {
	config := sarama.NewConfig()
	config.Producer.Return.Successes = false

	return sarama.NewAsyncProducer(brokers,config)
}