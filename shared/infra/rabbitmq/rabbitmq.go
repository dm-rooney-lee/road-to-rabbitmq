package rabbitmq

import (
    "context"
    "fmt"

    amqp "github.com/rabbitmq/amqp091-go"
)

// Client wraps a RabbitMQ channel and implements both Publisher and Consumer.
type Client struct {
    Conn *amqp.Connection
    Ch   *amqp.Channel
}

// NewClient connects to RabbitMQ and opens a channel.
func NewClient(url string) (*Client, error) {
    conn, err := amqp.Dial(url)
    if err != nil {
        return nil, fmt.Errorf("connect to RabbitMQ: %w", err)
    }

    ch, err := conn.Channel()
    if err != nil {
        conn.Close()
        return nil, fmt.Errorf("open channel: %w", err)
    }

    return &Client{Conn: conn, Ch: ch}, nil
}

// ExchangeConfig configures exchange declaration. Zero values map to RabbitMQ defaults.
type ExchangeConfig struct {
    Type       string
    Durable    bool
    AutoDelete bool
    Internal   bool
    NoWait     bool
    Args       amqp.Table
}

// ExchangeDeclare declares an exchange on the channel.
func (c *Client) ExchangeDeclare(name string, cfg ExchangeConfig) error {
    return c.Ch.ExchangeDeclare(
        name,
        cfg.Type,
        cfg.Durable,
        cfg.AutoDelete,
        cfg.Internal,
        cfg.NoWait,
        cfg.Args,
    )
}

// QueueDeclareConfig configures queue declaration. Zero values map to RabbitMQ defaults.
type QueueDeclareConfig struct {
    Durable    bool
    AutoDelete bool
    Exclusive  bool
    NoWait     bool
    Args       amqp.Table
}

// QueueDeclare declares a queue on the channel.
func (c *Client) QueueDeclare(name string, cfg QueueDeclareConfig) (amqp.Queue, error) {
    return c.Ch.QueueDeclare(
        name,
        cfg.Durable,
        cfg.AutoDelete,
        cfg.Exclusive,
        cfg.NoWait,
        cfg.Args,
    )
}

type QueueBindConfig struct {
    Exchange string
    Key      string
    NoWait   bool
    Args     amqp.Table
}

func (c *Client) QueueBind(name string, cfg QueueBindConfig) error {
    if err := c.Ch.QueueBind(name, cfg.Key, cfg.Exchange, cfg.NoWait, cfg.Args); err != nil {
        return fmt.Errorf("QueueBind: %w", err)
    }

    return nil
}

// PublishConfig configures message publishing. Zero values map to RabbitMQ defaults.
type PublishConfig struct {
    Exchange  string
    Key       string
    Mandatory bool
    Immediate bool
    Msg       amqp.Publishing
}

// Publish sends a message.
func (c *Client) Publish(cfg PublishConfig) error {
    return c.Ch.Publish(cfg.Exchange, cfg.Key, cfg.Mandatory, cfg.Immediate, cfg.Msg)
}

// PublishWithContext sends a message with a context.
func (c *Client) PublishWithContext(ctx context.Context, cfg PublishConfig) error {
    return c.Ch.PublishWithContext(ctx, cfg.Exchange, cfg.Key, cfg.Mandatory, cfg.Immediate, cfg.Msg)
}

// ConsumeConfig configures message consumption. Zero values map to RabbitMQ defaults.
type ConsumeConfig struct {
    Queue     string
    Consumer  string
    AutoAck   bool
    Exclusive bool
    NoLocal   bool
    NoWait    bool
    Args      amqp.Table
}

// Consume starts listening on a queue.
func (c *Client) Consume(cfg ConsumeConfig) (<-chan amqp.Delivery, error) {
    return c.Ch.Consume(
        cfg.Queue,
        cfg.Consumer,
        cfg.AutoAck,
        cfg.Exclusive,
        cfg.NoLocal,
        cfg.NoWait,
        cfg.Args,
    )
}

// ConsumeWithContext starts listening on a queue with a context.
func (c *Client) ConsumeWithContext(ctx context.Context, cfg ConsumeConfig) (<-chan amqp.Delivery, error) {
    return c.Ch.ConsumeWithContext(
        ctx,
        cfg.Queue,
        cfg.Consumer,
        cfg.AutoAck,
        cfg.Exclusive,
        cfg.NoLocal,
        cfg.NoWait,
        cfg.Args,
    )
}

// CloseChannel closes the channel.
func (c *Client) CloseChannel() error {
    return c.Ch.Close()
}

// Close closes the channel and connection.
func (c *Client) Close() error {
    if err := c.CloseChannel(); err != nil {
        c.Conn.Close()
        return err
    }
    return c.Conn.Close()
}
