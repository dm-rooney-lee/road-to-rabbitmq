package main

import (
	"context"
	"log"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"road-to-rabbitmq/shared/infra/rabbitmq"
)

func main() {
	client, err := rabbitmq.NewClient("amqp://guest:guest@localhost:5672/")
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	if err = client.ExchangeDeclare("logs", rabbitmq.ExchangeConfig{
		Type: "fanout",
	}); err != nil {
		log.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	body := "hello"
	err = client.PublishWithContext(ctx, rabbitmq.PublishConfig{
		Exchange: "logs",
		Msg: amqp.Publishing{
			ContentType: "text/plain",
			Body:        []byte(body),
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("[x] Sent %s", body)
}
