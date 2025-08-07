package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"

	"github.com/IBM/sarama"
	"github.com/joho/godotenv"
	_ "github.com/lib/pq"
)

 type Order struct {
	ID   int `json:"id"`
	Item  string  `json:"item"`
	Amount int  `json:"amonut"`
	Status string `json:"status"`
 }

 var producer sarama.SyncProducer

 var db *sql.DB


 func InitKafka() {
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true

	var err error

	producer, err = sarama.NewSyncProducer([]string{"localhost:9092"}, config)
	if err != nil {
		log.Fatal("could not connect to kafka", err)
	}

	
	fmt.Println("connected to kafka")
 }

func InitDB() {
  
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
		log.Fatal("Could not connect to databse", err)
		return
	}

	

	if err := db.Ping(); err != nil {
		log.Fatal("could not reach postgres database")
	}
	fmt.Println("connected to database")
  
}

func createOrderHandler(w http.ResponseWriter, r *http.Request) {
     
	if r.Method != http.MethodPost {
		http.Error(w, "Only post method allowed", http.StatusMethodNotAllowed)
		return
	}

	var order Order

    if err := json.NewDecoder(r.Body).Decode(&order); err != nil {
		http.Error(w, "failed to send event", http.StatusBadRequest)
		return
	}

	//order.ID = 1  // from db

	err := db.QueryRow(
		"INSERT INTO orders (item, amount, status) VALUES ($1, $2,$3) RETURNING id",
		order.Item, order.Amount, "created",
	).Scan(&order.ID)

	  if err != nil {
        http.Error(w, "Failed to insert order into DB: "+err.Error(), http.StatusInternalServerError)
        return
    }

	order.Status = "created"
	 
	 
	  msgBytes, _ := json.Marshal(order)
      kafkaMsg := &sarama.ProducerMessage{
        Topic: "order_created",
        Value: sarama.StringEncoder(msgBytes),
    }
	
	_,_, err = producer.SendMessage(kafkaMsg)
	

	if err != nil {
		http.Error(w, err.Error(),http.StatusInternalServerError)
		return
	}

	fmt.Printf(" Order saved in DB & published to Kafka: %+v\n", order)

    w.Header().Set("Content-Type", "application/json")
    json.NewEncoder(w).Encode(order)

	
}

func main() {

	InitKafka()
	InitDB()
	
    defer db.Close()
	defer producer.Close()

	http.HandleFunc("/orders", createOrderHandler)
	fmt.Println("Order service running on http://localhost:8080")
	log.Fatal(http.ListenAndServe(":8080", nil))
}


     