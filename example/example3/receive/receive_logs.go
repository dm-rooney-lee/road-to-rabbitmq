package main

import (
	"log"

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

	queue, err := client.QueueDeclare("", rabbitmq.QueueDeclareConfig{
		Exclusive: true,
	})
	if err != nil {
		log.Fatal(err)
	}

	err = client.QueueBind(queue.Name, rabbitmq.QueueBindConfig{
		Exchange: "logs",
	})
	if err != nil {
		log.Fatal(err)
	}

	msgs, err := client.Consume(rabbitmq.ConsumeConfig{
		Queue:   queue.Name,
		AutoAck: true,
	})
	if err != nil {
		log.Fatal(err)
	}

	log.Printf("[*] Waiting for logs. To exit press CTRL+C")
	for d := range msgs {
		log.Printf("[x] received: %s", d.Body)
	}
}
