package helloworld

import (
	"context"
	"log"
	"time"

	"road-to-rabbitmq/shared/infra/rabbitmq"

	amqp "github.com/rabbitmq/amqp091-go"
)

func RunExample() {
	client, err := rabbitmq.NewClient("amqp://guest:guest@localhost:5672/")
	if err != nil {
		log.Fatal(err)
	}

	queue, err := client.QueueDeclare("hello", rabbitmq.QueueDeclareConfig{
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

	body := "hello world"
	err = client.PublishWithContext(ctx, rabbitmq.PublishConfig{
		Key: queue.Name,
		Msg: amqp.Publishing{
			ContentType: "text/plain",
			Body:        []byte(body),
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	log.Printf(" [x] Sent %s\n", body)

	msgs, err := client.Consume(rabbitmq.ConsumeConfig{
		Queue:   queue.Name,
		AutoAck: true,
	})
	if err != nil {
		log.Fatal(err)
	}

	byteCh := make(chan []byte)
	go func() {
		for d := range msgs {
			byteCh <- d.Body
		}
		close(byteCh)
	}()

	client.Close()
	for d := range byteCh {
		log.Printf("Received: %s\n", d)
	}
}
