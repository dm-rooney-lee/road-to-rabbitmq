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

	queue, err := client.QueueDeclare("task_queue", rabbitmq.QueueDeclareConfig{
		Durable: true,
		Args: amqp.Table{
			amqp.QueueTypeArg: amqp.QueueTypeQuorum,
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	args := []string{
		"First message.",
		"Second message..",
		"Third message...",
		"Fourth message....",
		"Fifth message.....",
	}

	for _, arg := range args {
		err = client.PublishWithContext(ctx, rabbitmq.PublishConfig{
			Key: queue.Name,
			Msg: amqp.Publishing{
				ContentType:  "text/plain",
				DeliveryMode: amqp.Persistent,
				Body:         []byte(arg),
			},
		})
		if err != nil {
			log.Fatal(err)
		}
		log.Printf("[x] Sent %s", arg)
	}
}
