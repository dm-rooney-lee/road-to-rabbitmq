package workqueues

import (
    "bytes"
    "context"
    "fmt"
    "log"
    "os"
    "os/signal"
    "syscall"
    "time"

    amqp "github.com/rabbitmq/amqp091-go"
    "road-to-rabbitmq/shared/infra/rabbitmq"
)

func RunExample() {
    url := "amqp://guest:guest@localhost:5672/"
    client, err := newClient(url)
    if err != nil {
        log.Fatal(err)
    }
    defer client.Close()

    queue, err := queueDeclare(client)
    if err != nil {
        log.Fatal(err)
    }

    args := []string{
        "First message.",
        "Second message..",
        "Third message...",
        "Fourth message....",
        "Fifth message.....",
    }
    for _, arg := range args {
        if err = publish(client, queue, arg); err != nil {
            log.Fatal(err)
        }
    }

    go worker(1, url)
    go worker(2, url)

    sigCh := make(chan os.Signal, 1)
    signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
    <-sigCh
}

func worker(num int, url string) {
    client, err := newClient(url)
    if err != nil {
        log.Fatal(err)
    }
    defer client.Close()

    queue, err := queueDeclare(client)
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

    msgs, err := consume(client, queue)
    if err != nil {
        log.Fatal(err)
    }

    for d := range msgs {
        b := d.Body
        log.Printf("Worker %d Received: %s\n", num, b)
        dotCount := bytes.Count(b, []byte("."))
        t := time.Duration(dotCount)
        time.Sleep(t * time.Second)
        d.Ack(false)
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
    queue, err := client.QueueDeclare("task_queue", rabbitmq.QueueConfig{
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

func publish(client *rabbitmq.Client, queue amqp.Queue, arg string) error {
    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()

    body := arg
    err := client.PublishWithContext(ctx, rabbitmq.PublishConfig{
        Key: queue.Name,
        Msg: amqp.Publishing{
            ContentType:  "text/plain",
            DeliveryMode: amqp.Persistent,
            Body:         []byte(body),
        },
    })
    if err != nil {
        return fmt.Errorf("PublishWithContext: %w", err)
    }

    log.Printf("[x] Sent %s\n", body)

    return nil
}

func consume(client *rabbitmq.Client, queue amqp.Queue) (<-chan amqp.Delivery, error) {
    return client.Consume(rabbitmq.ConsumeConfig{
        Queue: queue.Name,
    })
}
