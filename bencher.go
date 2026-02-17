package main

import (
	"log"
	"os"
	"time"

	"github.com/Azure/go-amqp"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

type BencherFlags struct {
	verbose bool

	payloadSize  uint64
	payloadCount uint64
	connections  uint64
	goroutines   uint64
	producers    uint64
	consumers    uint64
	maxInTransit uint64
	durable      bool
	fullyRandom  bool
	cleanup      bool
	interval     time.Duration

	receiverCode string
	messageType  string

	outboxSocketAddr string
	outboxAmqpUser   string
	outboxAmqpPass   string
	outboxReply      string
	outbox           string
	sendEvent        string

	inbox           string
	inboxSocketAddr string
	inboxAmqpUser   string
	inboxAmqpPass   string
}

type Bencher struct {
	BencherFlags

	outboxConnOpts *AMQPConnOpts
	inboxConnOpts  *AMQPConnOpts
	outboxConn     *AMQPConn
	inboxConn      *AMQPConn

	tracker *Tracker
	queues  *Queues
}

func NewBencher() *Bencher {
	return &Bencher{}
}

// prepareOutbox connects the the sender endpoint broker and sets up senders for the outbox and
// receivers for the send event and outbox reply queues
func (b *Bencher) ConnectQueues() {
	var err error
	if b.inboxConnOpts != nil {
		b.inboxConnOpts.username = b.inboxAmqpUser
		b.inboxConnOpts.password = b.inboxAmqpPass

		b.inboxConn, err = newAMQPConn(b.inboxConnOpts)
		if err != nil {
			log.Fatal("Unable to create inbox AMQP client:", err)
		}
	}

	if b.outboxConnOpts != nil {
		b.outboxConnOpts.username = b.outboxAmqpUser
		b.outboxConnOpts.password = b.outboxAmqpPass

		b.outboxConn, err = newAMQPConn(b.outboxConnOpts)
		if err != nil {
			log.Fatal("Unable to create outbox AMQP client:", err)
		}
	}
}

func (b *Bencher) ConfigureTracker(trackerCount int, payloadSize uint64) {
	b.tracker = &Tracker{
		PayloadSize: int(payloadSize),
		Trackables:  make([]*Trackable, trackerCount),
	}
}

func (b *Bencher) CreateQueueEndpointOutbox(conn *AMQPConn, trackID int, isTracing bool, eventFlags int, queue string) *SenderQueue {
	sendTracker := NewTrackable()
	sendTracker.Name = "Sent to outbox"
	sendTracker.Limit = b.payloadCount
	b.tracker.Trackables[trackID] = sendTracker

	receiveQueue := &SenderQueue{
		MsgCreator: &MadesMsgCreator{
			testID:       uuid.NewString()[0:8],
			receiverCode: b.receiverCode,
			messageType:  b.messageType,
			isTracing:    isTracing,
			eventFlags:   eventFlags,
			durable:      b.durable,
			size:         int(b.payloadSize),
			fullyRandom:  b.fullyRandom,
		},
		Queue:      NewQueue(sendTracker),
		senders:    conn.senders[queue],
		goroutines: int(b.goroutines),
		sendChan:   make(MessageEventListener, 1000),
	}

	return receiveQueue
}

func (b *Bencher) CreateQueueEndpointOutboxReply(trackID int, queue string) *ReceiveQueue {
	replyTracker := NewTrackable()
	replyTracker.Name = "Sent to broker"
	replyTracker.Limit = b.payloadCount
	b.tracker.Trackables[trackID] = replyTracker

	receiveQueue := &ReceiveQueue{
		IdentifyMsg: HandleMadesReplyMessage,
		Queue:       NewQueue(replyTracker),
		receivers:   b.outboxConn.receivers[queue],
	}

	return receiveQueue
}

func (b *Bencher) CreateQueueEndpointSendEvent(trackID int, queue string) *ReceiveQueue {
	deliveryTracker := NewTrackable()
	deliveryTracker.Name = "Delivery event"
	deliveryTracker.Limit = b.payloadCount
	b.tracker.Trackables[trackID] = deliveryTracker

	receivedTracker := NewTrackable()
	receivedTracker.Name = "Received event"
	receivedTracker.Limit = b.payloadCount
	b.tracker.Trackables[trackID+1] = receivedTracker

	receiveQueue := &ReceiveQueue{
		IdentifyMsg: HandleMadesSendEventMessage,
		Queue:       NewQueue(deliveryTracker, receivedTracker),
		receivers:   b.outboxConn.receivers[queue],
	}

	return receiveQueue
}

func (b *Bencher) CreateQueueEndpointSendEventTracing(trackID int, queue string) *ReceiveQueue {
	receivedTracker := NewTrackable()
	receivedTracker.Name = "Received event"
	receivedTracker.Limit = b.payloadCount
	b.tracker.Trackables[trackID] = receivedTracker

	receiveQueue := &ReceiveQueue{
		IdentifyMsg: HandleMadesSendEventMessage,
		Queue:       NewQueue(receivedTracker),
		receivers:   b.outboxConn.receivers[queue],
	}

	return receiveQueue
}

func (b *Bencher) CreateQueueEndpointInbox(trackID int, queue string) *ReceiveQueue {
	inboxTracker := NewTrackable()
	inboxTracker.Name = "Received in inbox"
	inboxTracker.Limit = b.payloadCount
	b.tracker.Trackables[trackID] = inboxTracker

	receiveQueue := &ReceiveQueue{
		IdentifyMsg: HandleMadesInboxMessage,
		Queue:       NewQueue(inboxTracker),
		receivers:   b.inboxConn.receivers[queue],
	}

	return receiveQueue
}

func (b *Bencher) CreateQueueToolboxOutboxReply(trackID int, queue string) *ReceiveQueue {
	replyTracker := NewTrackable()
	replyTracker.Name = "Received reply"
	replyTracker.Limit = b.payloadCount
	b.tracker.Trackables[trackID] = replyTracker

	receiveQueue := &ReceiveQueue{
		IdentifyMsg: HandleToolboxReplyMessage,
		Queue:       NewQueue(replyTracker),
		receivers:   b.outboxConn.receivers[queue],
	}

	return receiveQueue
}

func (b *Bencher) CleanQueues() {
	if !b.cleanup {
		zap.L().Info("Skipping queue cleanup")
		return
	}
	receivers := []*amqp.Receiver{}
	if b.outboxConn != nil && b.outboxConn.receivers != nil {
		for _, recvs := range b.outboxConn.receivers {
			receivers = append(receivers, recvs...)
		}
	}
	if b.inboxConn != nil && b.inboxConn.receivers != nil {
		for _, recvs := range b.inboxConn.receivers {
			receivers = append(receivers, recvs...)
		}
	}
	cleanReceivers(receivers...)
}

func (b *Bencher) ConfigureForEndpoint() {
	b.outboxConnOpts = &AMQPConnOpts{
		socketAddr:  b.outboxSocketAddr,
		connections: int(b.connections),
		producers:   int(b.producers),
		consumers:   int(b.consumers),
		sendQueues:  []string{b.outbox},
		recvQueues:  []string{b.outboxReply, b.sendEvent, b.outbox},
	}
	b.inboxConnOpts = &AMQPConnOpts{
		connections: int(b.connections),
		producers:   int(b.producers),
		consumers:   int(b.consumers),
		socketAddr:  b.inboxSocketAddr,
		recvQueues:  []string{b.inbox},
	}

	b.ConnectQueues()
	b.CleanQueues()
	// Close outbox receiver
	b.outboxConn.receivers[b.outbox].Close()

	b.ConfigureTracker(5, b.payloadSize)

	outboxQueue := b.CreateQueueEndpointOutbox(b.outboxConn, 0, false, 0b1111, b.outbox)

	outboxReplyQueue := b.CreateQueueEndpointOutboxReply(1, b.outboxReply)
	inboxQueue := b.CreateQueueEndpointInbox(2, b.inbox)

	sendEventQueue := b.CreateQueueEndpointSendEvent(3, b.sendEvent)
	sendEventQueue.listenerType = 1 // receive event

	b.queues = &Queues{
		SenderQueue: outboxQueue,
		ReceiveQueues: []*ReceiveQueue{
			outboxReplyQueue,
			inboxQueue,
			sendEventQueue,
		},
	}
}

func (b *Bencher) ConfigureQueues() {
	if b.interval == 0 {
		// Allow a new message to be sent each time a message is received in the last configured queue
		sendQueue := b.queues.SenderQueue
		recvQueue := b.queues.ReceiveQueues[len(b.queues.ReceiveQueues)-1]
		recvQueue.listener = sendQueue.sendChan
	}
}

func (b *Bencher) ConfigureForEndpointTracing() {
	b.outboxConnOpts = &AMQPConnOpts{
		connections: int(b.connections),
		producers:   int(b.producers),
		consumers:   int(b.consumers),
		socketAddr:  b.outboxSocketAddr,
		sendQueues:  []string{b.outbox},
		recvQueues:  []string{b.outboxReply, b.sendEvent, b.outbox},
	}

	b.ConnectQueues()
	b.CleanQueues()
	// Close outbox receiver
	b.outboxConn.receivers[b.outbox].Close()

	b.ConfigureTracker(3, 1)

	outboxQueue := b.CreateQueueEndpointOutbox(b.outboxConn, 0, true, 0b111, b.outbox)

	outboxReplyQueue := b.CreateQueueEndpointOutboxReply(1, b.outboxReply)

	sendEventQueue := b.CreateQueueEndpointSendEventTracing(2, b.sendEvent)

	b.queues = &Queues{
		SenderQueue: outboxQueue,
		ReceiveQueues: []*ReceiveQueue{
			outboxReplyQueue,
			sendEventQueue,
		},
	}
}

func (b *Bencher) ConfigureForAMQP() {
	b.outboxConnOpts = &AMQPConnOpts{
		connections: int(b.connections),
		producers:   int(b.producers),
		consumers:   int(b.consumers),
		socketAddr:  b.inboxSocketAddr,
		sendQueues:  []string{b.inbox},
	}
	b.inboxConnOpts = &AMQPConnOpts{
		connections: int(b.connections),
		producers:   int(b.producers),
		consumers:   int(b.consumers),
		socketAddr:  b.inboxSocketAddr,
		recvQueues:  []string{b.inbox},
	}

	b.ConnectQueues()
	b.CleanQueues()

	b.ConfigureTracker(2, b.payloadSize)

	outboxQueue := b.CreateQueueEndpointOutbox(b.outboxConn, 0, false, 0b10, b.inbox)

	inboxQueue := b.CreateQueueEndpointInbox(1, b.inbox)

	b.queues = &Queues{
		SenderQueue:   outboxQueue,
		ReceiveQueues: []*ReceiveQueue{inboxQueue},
	}

}
func (b *Bencher) ConfigureForToolbox() {
	b.outboxConnOpts = &AMQPConnOpts{
		connections: int(b.connections),
		producers:   int(b.producers),
		consumers:   int(b.consumers),
		socketAddr:  b.outboxSocketAddr,
		sendQueues:  []string{b.outbox},
		recvQueues:  []string{b.outboxReply, b.outbox},
	}
	b.inboxConnOpts = &AMQPConnOpts{
		connections: int(b.connections),
		producers:   int(b.producers),
		consumers:   int(b.consumers),
		socketAddr:  b.inboxSocketAddr,
		recvQueues:  []string{b.inbox},
	}

	b.ConnectQueues()
	b.CleanQueues()
	// Close outbox receiver
	b.outboxConn.receivers[b.outbox].Close()

	b.ConfigureTracker(3, b.payloadSize)

	outboxQueue := b.CreateQueueEndpointOutbox(b.outboxConn, 0, false, 0b11, b.outbox)

	inboxQueue := b.CreateQueueEndpointInbox(1, b.inbox)

	outboxReplyQueue := b.CreateQueueToolboxOutboxReply(2, b.outboxReply)

	b.queues = &Queues{
		SenderQueue: outboxQueue,
		ReceiveQueues: []*ReceiveQueue{
			outboxReplyQueue,
			inboxQueue,
		},
	}
}

func (b *Bencher) startBenching() {
	go func() {
		for i := 1; b.tracker.End.IsZero(); i++ {
			log.Printf("Intermediate Report #%d\n", i)
			b.tracker.BenchResults(os.Stdout)
			time.Sleep(time.Second * 2)
		}
	}()

	b.tracker.SetStart(time.Now())
	b.queues.Start()
	b.startSending()
	b.tracker.AwaitEnd()
}

func (b *Bencher) startSending() {
	sendQueue := b.queues.SenderQueue
	if b.interval > 0 {
		// If an interval is set, send messages at that interval.
		go func() {
			ticker := time.NewTicker(b.interval)
			defer ticker.Stop()
			if b.payloadCount > 0 {
				for i := uint64(0); i < b.payloadCount; i++ {
					<-ticker.C
					sendQueue.sendChan <- i
				}
			} else {
				for {
					<-ticker.C
					sendQueue.sendChan <- 0
				}
			}
		}()
	} else {
		// Send messages as fast as possible, but do not exceed maxInTransit if it is set
		if b.maxInTransit > 0 {
			// Send an initial batch of messages up to the maxInTransit limit
			// After that, send a new message each time a message is received in the last configured queue
			toSendNow := b.maxInTransit
			if b.payloadCount > 0 && toSendNow > b.payloadCount {
				toSendNow = b.payloadCount
			}
			for i := uint64(0); i < toSendNow; i++ {
				sendQueue.sendChan <- i
			}
		} else {
			initialMsgs := b.payloadCount
			if initialMsgs <= 0 {
				// Max uint64
				initialMsgs = ^uint64(0)
			}
			for i := uint64(0); i < initialMsgs; i++ {
				sendQueue.sendChan <- i
			}
		}
	}
}

/*func (bencher *Bencher) printMissing() {
	missingEvents := make([]string, 0, 5)
	for id, msg := range bencher.messageStatsByMsgID {
		if msg.timeCreated.IsZero() {
			missingEvents = append(missingEvents, "CREATED")
		}
		if msg.timeAccepted.IsZero() {
			missingEvents = append(missingEvents, "ACCEPTED")
		}
		if msg.timeReceived.IsZero() {
			missingEvents = append(missingEvents, "RECEIVED")
		}
		if msg.timeDeliveredEvent.IsZero() {
			missingEvents = append(missingEvents, "ACK_DELIVERED")
		}
		if msg.timeReceivedEvent.IsZero() {
			missingEvents = append(missingEvents, "ACK_RECEIVED")
		}
		if len(missingEvents) > 0 {
			fmt.Printf("MessageID: %s missing events: [%s]\n", id, strings.Join(missingEvents, ", "))
			// Reset array
			missingEvents = missingEvents[:0]
		}
	}

	for id, msg := range bencher.messageStatsByBaMsgID {
		if msg.timeCreated.IsZero() {
			missingEvents = append(missingEvents, "CREATED")
		}
		if msg.timeAccepted.IsZero() {
			missingEvents = append(missingEvents, "ACCEPTED")
		}
		if msg.timeReceived.IsZero() {
			missingEvents = append(missingEvents, "RECEIVED")
		}
		if msg.timeDeliveredEvent.IsZero() {
			missingEvents = append(missingEvents, "ACK_DELIVERED")
		}
		if msg.timeReceivedEvent.IsZero() {
			missingEvents = append(missingEvents, "ACK_RECEIVED")
		}
		if len(missingEvents) > 0 {
			fmt.Printf("BAMessageID: %s missing events: [%s]\n", id, strings.Join(missingEvents, ", "))
			// Reset array
			missingEvents = missingEvents[:0]
		}
	}
}*/

func (b *Bencher) close() {
	if b.outboxConn != nil {
		b.outboxConn.Close()
	}

	if b.inboxConn != nil {
		b.inboxConn.Close()
	}
}
