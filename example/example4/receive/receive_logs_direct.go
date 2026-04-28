package main

import (
    "log"
    "os"

    "road-to-rabbitmq/shared/infra/rabbitmq"
)

func main() {
    client, err := rabbitmq.NewClient("amqp://guest:guest@localhost:5672/")
    if err != nil {
        log.Fatal(err)
    }
    defer client.Close()

    if err = client.ExchangeDeclare("logs_direct", rabbitmq.ExchangeConfig{
        Type: "direct",
    }); err != nil {
        log.Fatal(err)
    }

    queue, err := client.QueueDeclare("", rabbitmq.QueueDeclareConfig{
        Exclusive: true,
    })
    if err != nil {
        log.Fatal(err)
    }

    if len(os.Args) < 2 {
        log.Printf("Usage: %s [info] [warning] [error]", os.Args[0])
        os.Exit(0)
    }
    for _, arg := range os.Args[1:] {
        log.Printf("Binding queue %s to exchange %s with routing key %s", queue.Name, "logs_direct", arg)
        err = client.QueueBind(queue.Name, rabbitmq.QueueBindConfig{
            Exchange: "logs_direct",
            Key:      arg,
        })
        if err != nil {
            log.Fatal(err)
        }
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
