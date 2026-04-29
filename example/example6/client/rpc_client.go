package main

import (
	"context"
	"log"
	"math/rand"
	"strconv"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"road-to-rabbitmq/shared/infra/rabbitmq"
)

func main() {
	r := rand.New(rand.NewSource(time.Now().UnixNano()))

	nums := []int{
		r.Intn(30),
		r.Intn(30),
		r.Intn(30),
		r.Intn(30),
		r.Intn(30),
	}
	for _, n := range nums {
		log.Printf("[x] Requesting fib(%d)", n)
		res, err := fibonacciRPC(n)
		if err != nil {
			log.Fatal(err)
		}

		log.Printf("[.] Got %d", res)
	}
}

func fibonacciRPC(n int) (res int, err error) {
	client, err := rabbitmq.NewClient("amqp://guest:guest@localhost:5672/")
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	callbackQueue, err := client.QueueDeclare("", rabbitmq.QueueDeclareConfig{
		Exclusive: true,
	})
	if err != nil {
		log.Fatal(err)
	}

	msgs, err := client.Consume(rabbitmq.ConsumeConfig{
		Queue:   callbackQueue.Name,
		AutoAck: true,
	})
	if err != nil {
		log.Fatal(err)
	}

	corrId := randomString(32)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err = client.PublishWithContext(ctx, rabbitmq.PublishConfig{
		Key: "rpc_queue",
		Msg: amqp.Publishing{
			ContentType:   "text/plain",
			CorrelationId: corrId,
			ReplyTo:       callbackQueue.Name,
			Body:          []byte(strconv.Itoa(n)),
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	// listen to callback queue
	for d := range msgs {
		if corrId == d.CorrelationId {
			res, err = strconv.Atoi(string(d.Body))
			if err != nil {
				log.Fatal(err)
			}
			break
		}
	}

	return
}

func randomString(l int) string {
	bytes := make([]byte, l)
	for i := 0; i < l; i++ {
		bytes[i] = byte(randInt(65, 90))
	}
	return string(bytes)
}

func randInt(min int, max int) int {
	return min + rand.Intn(max-min)
}
