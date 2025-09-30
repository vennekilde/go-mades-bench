package main

import (
	"context"
	"errors"
	"log"
	"math/rand"
	"sync/atomic"
	"time"

	"github.com/Azure/go-amqp"
	"go.uber.org/zap"
)

type MsgType int

const (
	MsgTypeTracing   MsgType = 0
	MsgTypeOutbox    MsgType = 0
	MsgTypeInbox     MsgType = 0
	MsgTypeReply     MsgType = 0
	MsgTypeDelivered MsgType = 0
	MsgTypeReceived  MsgType = 1
)

type Queues struct {
	SenderQueue   *SenderQueue
	ReceiveQueues []*ReceiveQueue
}

func (bq *Queues) Start() {
	for _, queue := range bq.ReceiveQueues {
		go queue.Start()
	}

	go bq.SenderQueue.Start()
}

type Queue struct {
	Trackables   []*Trackable
	listener     MessageEventListener
	listenerType MsgType
}

func NewQueue(trackables ...*Trackable) Queue {
	queue := Queue{
		Trackables: trackables,
	}

	return queue
}

func (q *Queue) onMessage(msgID MessageID, msgType MsgType, msg *amqp.Message) {
	dur := time.Since(msgID.CreationTime)
	var size uint64
	if msg != nil && len(msg.Data) > 0 {
		size = uint64(len(msg.Data[0]))
	}
	if q.listener != nil && q.listenerType == msgType {
		q.listener <- msgID.SequenceID
	}
	q.Trackables[msgType].Add(dur, size)
}

type MsgCreator interface {
	New() *amqp.Message
	Fill(msg *amqp.Message, id uint64) MessageID
}

type MadesMsgCreator struct {
	testID       string
	size         int
	receiverCode string
	messageType  string
	eventFlags   int
	isTracing    bool
	durable      bool
	fullyRandom  bool
}

func (c *MadesMsgCreator) New() *amqp.Message {
	payload := make([]byte, c.size)
	fillPayloadWithData(payload)

	msg := &amqp.Message{
		Data: [][]byte{payload},
		ApplicationProperties: map[string]interface{}{
			"receiverCode":      c.receiverCode,
			"messageType":       c.messageType,
			"businessType":      c.messageType,
			"isTracingMessage":  c.isTracing,
			"senderApplication": "Go-MADES-Bench",
		},
		Properties: &amqp.MessageProperties{},
		Header: &amqp.MessageHeader{
			Durable: c.durable,
		},
	}

	return msg
}

func (c *MadesMsgCreator) Fill(msg *amqp.Message, id uint64) MessageID {
	if c.fullyRandom {
		fillPayloadWithData(msg.Data[0])
	} else {
		// randomize a few bytes
		for range 5 {
			msg.Data[0][rand.Intn(len(msg.Data[0]))] = byte(rand.Uint32())
		}
	}

	creationTime := time.Now()
	msgID := MessageID{
		TestID:       c.testID,
		SequenceID:   id,
		CreationTime: creationTime,
	}
	baMessageID := CreateMsgID(msgID)
	msg.ApplicationProperties["baMessageID"] = baMessageID
	msg.Properties.CreationTime = &creationTime
	msg.Properties.CorrelationID = baMessageID

	return msgID
}

func fillPayloadWithData(data []byte) {
	// #nosec G404 - Intentionally using weak random number generator math/rand, as this is only for random payload data
	// No need to waste cpu time with crypto/rand
	_, err := rand.Read(data)
	if err != nil {
		log.Fatal("Creating pseudo random payload:", err)
	}
}

type MessageEventListener chan uint64

type SenderQueue struct {
	Queue
	MsgCreator MsgCreator

	senders    []*amqp.Sender
	goroutines int
	sendChan   MessageEventListener

	maxUnacknowledged uint64
}

func (s *SenderQueue) Start() {
	var n atomic.Uint64
	limit := s.Queue.Trackables[MsgTypeOutbox].Limit

	for i := 0; i < len(s.senders); i++ {
		for k := range s.goroutines {
			log.Printf("starting sender: %d, using sender %d", i*s.goroutines+k, i%len(s.senders))
			go func(id int) {
				sender := s.senders[id%len(s.senders)]
				msg := s.MsgCreator.New()
				for {
					<-s.sendChan
					id := n.Add(1)
					if id > limit && limit > 0 {
						for {
							// empty queue
							<-s.sendChan
						}
					}
					s.Send(sender, id, msg)
				}
			}(i)
		}
	}

	if s.sendChan != nil {
		if s.maxUnacknowledged > 0 {
			toSendNow := s.maxUnacknowledged
			if limit > 0 && toSendNow > limit {
				toSendNow = limit
			}
			for i := uint64(0); i < toSendNow; i++ {
				s.sendChan <- i
			}
		} else {
			initialMsgs := limit
			if initialMsgs <= 0 {
				// Max uint64ubhyg fg
				initialMsgs = ^uint64(0)
			}
			for i := uint64(0); i < initialMsgs; i++ {
				s.sendChan <- i
			}
		}
	}
}

func (s *SenderQueue) Send(sender *amqp.Sender, id uint64, msg *amqp.Message) {
	ctx := context.Background()
	msgID := s.MsgCreator.Fill(msg, id)
	err := sender.Send(ctx, msg, nil)
	if err != nil {
		panic(err)
	}
	s.Queue.onMessage(msgID, MsgTypeOutbox, msg)
}

type ReceiveQueue struct {
	Queue
	IdentifyMsg func(msg *amqp.Message) (MessageID, MsgType, error)
	receivers   []*amqp.Receiver
}

func (r *ReceiveQueue) Start() {
	ctx := context.Background()
	for _, receiver := range r.receivers {
		go func(receiver *amqp.Receiver) {
			for {
				// Receive next message
				msg, err := receiver.Receive(ctx, nil)
				if err != nil {
					if r.Trackables[MsgTypeOutbox].Completed {
						break
					}
					zap.L().Fatal("Reading message from AMQP", zap.Error(err))
				}
				r.ReceiveMessage(msg)
				// Accept message
				err = receiver.AcceptMessage(ctx, msg)
				if err != nil {
					log.Fatal("Accepting message from AMQP:", err)
				}
			}
		}(receiver)
	}
}

func (r *ReceiveQueue) ReceiveMessage(msg *amqp.Message) {
	msgId, msgType, err := r.IdentifyMsg(msg)
	if err != nil {
		zap.L().Warn("unknown message", zap.Any("applicationProperties", msg.ApplicationProperties), zap.Any("properties", msg.Properties), zap.Error(err))
	}

	// only send to listener, if not already registered
	r.Queue.onMessage(msgId, msgType, msg)
}

func identifyMsg(msg *amqp.Message) (MessageID, error) {
	baMsgID, ok := msg.ApplicationProperties["baMessageID"].(string)
	if ok {
		msgIdent, err := ExtractMsgID(baMsgID)
		if err == nil {
			return msgIdent, nil
		}
	}

	if msg.Properties != nil && msg.Properties.CorrelationID != nil {
		baMsgID, ok = msg.Properties.CorrelationID.(string)
		if ok {
			msgIdent, err := ExtractMsgID(baMsgID)
			if err == nil {
				return msgIdent, nil
			}
		}
	}

	return MessageID{}, errors.New("unable to identify message")
}

func HandleMadesReplyMessage(msg *amqp.Message) (MessageID, MsgType, error) {
	msgIdent, err := identifyMsg(msg)
	if err != nil {
		return MessageID{}, 0, err
	}
	return msgIdent, MsgTypeReply, nil
}

func HandleToolboxReplyMessage(msg *amqp.Message) (MessageID, MsgType, error) {
	msgIdent, err := identifyMsg(msg)
	if err != nil {
		return MessageID{}, 0, err
	}
	return msgIdent, MsgTypeReply, nil
}

func HandleMadesInboxMessage(msg *amqp.Message) (MessageID, MsgType, error) {
	msgIdent, err := identifyMsg(msg)
	if err != nil {
		return MessageID{}, 0, err
	}
	return msgIdent, MsgTypeInbox, nil
}

func HandleMadesSendEventMessage(msg *amqp.Message) (MessageID, MsgType, error) {
	msgIdent, err := identifyMsg(msg)
	if err != nil {
		return MessageID{}, 0, err
	}

	if msg.Value != nil {
		switch msg.Value.(string) {
		case "DELIVERED":
			return msgIdent, MsgTypeDelivered, nil
		case "RECEIVED":
			return msgIdent, MsgTypeReceived, nil
		case "TRACING":
			return msgIdent, MsgTypeTracing, nil
		default:
			zap.L().Warn("unknown send event value",
				zap.Any("msgID", msgIdent),
				zap.Any("value", msg.Value))
		}
	}
	return MessageID{}, 0, errors.New("unknown message type")
}
