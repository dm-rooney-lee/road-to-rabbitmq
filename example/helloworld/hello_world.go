package helloworld

import (
    "context"
    "fmt"
    "log"
    "time"

    "road-to-rabbitmq/shared/infra/rabbitmq"

    amqp "github.com/rabbitmq/amqp091-go"
)

func RunExample() {
    client, err := newClient("amqp://guest:guest@localhost:5672/")
    if err != nil {
        log.Fatal(err)
    }

    queue, err := queueDeclare(client)
    if err != nil {
        log.Fatal(err)
    }

    if err = publish(client, queue); err != nil {
        log.Fatal(err)
    }

    msgs, err := consume(client, queue)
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

func newClient(url string) (*rabbitmq.Client, error) {
    client, err := rabbitmq.NewClient(url)
    if err != nil {
        return client, fmt.Errorf("rabbitmq new client: %w", err)
    }

    return client, nil
}

func queueDeclare(client *rabbitmq.Client) (amqp.Queue, error) {
    queue, err := client.QueueDeclare("hello", rabbitmq.QueueConfig{
        Durable: true,
        Args: amqp.Table{
            amqp.QueueTypeArg: amqp.QueueTypeQuorum,
        },
    })
    if err != nil {
        return amqp.Queue{}, fmt.Errorf("QueueDeclare: %w", err)
    }

    return queue, nil
}

func publish(client *rabbitmq.Client, queue amqp.Queue) error {
    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()

    body := "hello world"
    err := client.PublishWithContext(ctx, rabbitmq.PublishConfig{
        Key: queue.Name,
        Msg: amqp.Publishing{
            ContentType: "text/plain",
            Body:        []byte(body),
        },
    })
    if err != nil {
        return fmt.Errorf("PublishWithContext: %w", err)
    }

    log.Printf(" [x] Sent %s\n", body)

    return nil
}

func consume(client *rabbitmq.Client, queue amqp.Queue) (<-chan amqp.Delivery, error) {
    return client.Consume(rabbitmq.ConsumeConfig{
        Queue:   queue.Name,
        AutoAck: true,
    })
}
