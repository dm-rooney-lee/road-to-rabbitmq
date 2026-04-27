package pubsub

import (
    "context"
    "log"
    "time"

    amqp "github.com/rabbitmq/amqp091-go"
    "road-to-rabbitmq/shared/infra/rabbitmq"
)

func RunExample() {
    url := "amqp://guest:guest@localhost:5672/"
    client, err := rabbitmq.NewClient(url)
    if err != nil {
        log.Fatal(err)
    }
    defer client.Close()

    // fanout broadcasts all the messages to all the queues it knows.
    if err = client.ExchangeDeclare("logs", rabbitmq.ExchangeConfig{
        Type: "fanout",
    }); err != nil {
        log.Fatal(err)
    }

    // Temporary queue (non-durable queue with generated name) is created.
    queue, err := client.QueueDeclare("", rabbitmq.QueueDeclareConfig{
        Exclusive: true,
    })
    if err != nil {
        log.Fatal(err)
    }

    // bind the queue to exchange
    if err = client.QueueBind(queue.Name, rabbitmq.QueueBindConfig{
        Exchange: "logs",
    }); err != nil {
        log.Fatal(err)
    }

    msgs, err := client.Consume(rabbitmq.ConsumeConfig{
        Queue:   queue.Name,
        AutoAck: true,
    })
    if err != nil {
        log.Fatal(err)
    }

    go func() {
        for d := range msgs {
            log.Printf("[x] %s", d.Body)
        }
    }()

    log.Printf("[*] Waiting for logs. To exit press CTRL+C")
    time.Sleep(1 * time.Second)

    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()

    body := "hello log"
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

    var forever chan struct{}
    <-forever
}
