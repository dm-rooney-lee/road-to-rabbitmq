package main

import (
	"bytes"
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

	err = client.Ch.Qos(
		1,     // prefetch count
		0,     // prefetch size
		false, // global
	)
	if err != nil {
		log.Fatal(err)
	}

	msgs, err := client.Consume(rabbitmq.ConsumeConfig{
		Queue: queue.Name,
	})
	if err != nil {
		log.Fatal(err)
	}

	var forever chan struct{}

	go func() {
		for d := range msgs {
			log.Printf("Received: %s", d.Body)
			dotCount := bytes.Count(d.Body, []byte("."))
			time.Sleep(time.Duration(dotCount) * time.Second)
			d.Ack(false)
		}
	}()

	log.Printf("[*] Waiting for tasks. To exit press CTRL+C")
	<-forever
}
