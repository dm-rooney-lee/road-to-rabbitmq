package main

import (
	"context"
	"log"
	"strings"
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

	if err = client.ExchangeDeclare("logs_topic", rabbitmq.ExchangeConfig{
		Type: "topic",
	}); err != nil {
		log.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	args := []string{
		"# run like a wind",
		"kern.info sleep after you are dead",
		"memory.critical you should be studying",
		"nowhere.warning it should not be received except #",
	}
	for _, arg := range args {
		severity, body, _ := strings.Cut(arg, " ")
		err = client.PublishWithContext(ctx, rabbitmq.PublishConfig{
			Exchange: "logs_topic",
			Key:      severity,
			Msg: amqp.Publishing{
				ContentType: "text/plain",
				Body:        []byte(body),
			},
		})
		if err != nil {
			log.Fatal(err)
		}
		log.Printf("[x] Sent %s", arg)
	}
}
