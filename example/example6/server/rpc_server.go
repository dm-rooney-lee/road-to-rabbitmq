package main

import (
	"context"
	"log"
	"strconv"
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

	queue, err := client.QueueDeclare("rpc_queue", rabbitmq.QueueDeclareConfig{
		Durable: true,
	})
	if err != nil {
		log.Fatal(err)
	}

	err = client.Ch.Qos(1, 0, false)
	if err != nil {
		log.Fatal(err)
	}

	msgs, err := client.Consume(rabbitmq.ConsumeConfig{
		Queue: queue.Name,
	})
	if err != nil {
		log.Fatal(err)
	}

	for d := range msgs {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		n, err := strconv.Atoi(string(d.Body))
		if err != nil {
			log.Fatal(err)
		}

		log.Printf(" [.] fib(%d)", n)
		response := fib(n)

		err = client.PublishWithContext(ctx, rabbitmq.PublishConfig{
			Key: d.ReplyTo,
			Msg: amqp.Publishing{
				ContentType:   "text/plain",
				CorrelationId: d.CorrelationId,
				Body:          []byte(strconv.Itoa(response)),
			},
		})
		if err != nil {
			log.Fatal(err)
		}

		d.Ack(false)
	}

	log.Printf(" [*] Waiting for messages. To exit press CTRL+C")
}

func fib(n int) int {
	if n == 0 || n == 1 {
		return n
	} else {
		return fib(n-1) + fib(n-2)
	}
}
