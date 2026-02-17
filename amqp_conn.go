package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/Azure/go-amqp"
)

type AMQPConnOpts struct {
	socketAddr string

	connections int
	producers   int
	consumers   int

	sendQueues []string
	recvQueues []string

	username string
	password string
}

type amqpSenders []*amqp.Sender

func (r amqpSenders) Close() {
	for _, senders := range r {
		err := senders.Close(context.Background())
		if err != nil {
			log.Printf("unable to close sender amqp connection. err: %s\n", err.Error())
		}
	}
}

type amqpReceivers []*amqp.Receiver

func (r amqpReceivers) Close() {
	for _, receiver := range r {
		err := receiver.Close(context.Background())
		if err != nil {
			log.Printf("unable to close receiver amqp connection. err: %s\n", err.Error())
		}
	}
}

type AMQPConn struct {
	conns     []*amqp.Conn
	senders   map[string]amqpSenders
	receivers map[string]amqpReceivers
}

func newAMQPConn(opts *AMQPConnOpts) (c *AMQPConn, err error) {
	if opts.connections == 0 {
		opts.connections = opts.producers + opts.consumers
	}
	if opts.connections > (opts.producers*len(opts.sendQueues))+(opts.consumers*len(opts.recvQueues)) {
		opts.connections = (opts.producers * len(opts.sendQueues)) + (opts.consumers * len(opts.recvQueues))
	}
	if len(opts.sendQueues) > 0 && opts.producers == 0 {
		opts.producers = 1
	}
	if len(opts.recvQueues) > 0 && opts.consumers == 0 {
		opts.consumers = 1
	}
	c = &AMQPConn{
		conns:     make([]*amqp.Conn, opts.connections),
		senders:   make(map[string]amqpSenders),
		receivers: make(map[string]amqpReceivers),
	}

	// Create connections
	for i := range opts.connections {
		conn, err := c.createConnection(opts)
		if err != nil {
			return nil, err
		}
		c.conns[i] = conn
		log.Printf("created amqp connection: %s", opts.socketAddr)
	}

	connIndex := -1
	// Create sessions
	for _, queue := range opts.sendQueues {
		for range opts.producers {
			connIndex++
			if connIndex >= opts.connections {
				connIndex = 0
			}
			conn := c.conns[connIndex]
			sendSession, err := conn.NewSession(context.Background(), &amqp.SessionOptions{})
			if err != nil {
				return nil, fmt.Errorf("Creating AMQP sender session: %w", err)
			}

			// Create outbox sender
			sender, err := sendSession.NewSender(
				context.Background(),
				queue,
				&amqp.SenderOptions{
					Durability:       amqp.DurabilityUnsettledState,
					TargetDurability: amqp.DurabilityUnsettledState,
					TargetCapabilities: []string{
						// QPID broker capabilities
						"create-on-demand",
						"durable",
						"shared",
						// Artemis capabilities
						"queue",
					},
				},
			)
			if err != nil {
				return nil, fmt.Errorf("Creating sender link: %w", err)
			}
			c.senders[queue] = append(c.senders[queue], sender)
			log.Printf("created sender: %s on connection %d", queue, connIndex)
		}
	}

	for _, queue := range opts.recvQueues {
		for range opts.consumers {
			connIndex++
			if connIndex >= opts.connections {
				connIndex = 0
			}
			conn := c.conns[connIndex]
			recvSession, err := conn.NewSession(context.Background(), &amqp.SessionOptions{})
			if err != nil {
				return nil, fmt.Errorf("Creating AMQP outbox receive session: %w", err)
			}

			// Create outbox reply receiver
			receiver, err := recvSession.NewReceiver(
				context.Background(),
				queue,
				&amqp.ReceiverOptions{
					Credit:           1000,
					Durability:       amqp.DurabilityUnsettledState,
					SourceDurability: amqp.DurabilityUnsettledState,
					SourceCapabilities: []string{
						// QPID broker capabilities
						"create-on-demand",
						"durable",
						"shared",
						// Artemis capabilities
						"queue",
					},
				},
			)
			if err != nil {
				return nil, fmt.Errorf("Creating receiver link: %w", err)
			}
			c.receivers[queue] = append(c.receivers[queue], receiver)
			log.Printf("created receiver: %s on connection %d", queue, connIndex)
		}
	}

	return c, nil
}

func (c *AMQPConn) createConnection(opts *AMQPConnOpts) (*amqp.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Create outboxClient
	connOpts := amqp.ConnOptions{
		SASLType: amqp.SASLTypePlain(opts.username, opts.password),
	}
	if strings.HasPrefix(opts.socketAddr, "amqps://") {
		// #nosec G402 - Ignore InsecureSkipVerify: true. This is a benchmark tool, no need to enforce strict security checking
		connOpts.TLSConfig = &tls.Config{
			InsecureSkipVerify: true,
		}
	}

	conn, err := amqp.Dial(ctx, opts.socketAddr, &connOpts)
	if err != nil {
		return nil, fmt.Errorf("Dialing AMQP server: %w", err)
	}
	return conn, nil
}

func (c *AMQPConn) Close() {
	for _, senders := range c.senders {
		senders.Close()
	}
	for _, receivers := range c.receivers {
		receivers.Close()
	}

	for _, conn := range c.conns {
		err := conn.Close()
		if err != nil {
			log.Printf("unable to close amqp connection. err: %s\n", err.Error())
		}
	}
}
