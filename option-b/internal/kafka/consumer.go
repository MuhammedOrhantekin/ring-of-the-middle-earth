//go:build cgo

package kafka

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	ck "github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// ConsumerSet groups one librdkafka consumer per (topic, group-id) pair —
// spec §28 says "KafkaConsumer goroutines, one per subscribed topic".
//
// All consumers feed the same buffered eventCh (cap=100 per spec §28).
type ConsumerSet struct {
	bootstrap string
	codec     *AvroCodec

	wg     sync.WaitGroup
	events chan RawEvent

	mu             sync.Mutex
	consumers      []*ck.Consumer
	sharedConsumer *ck.Consumer // orders.validated consumer — used for leader detection
}

// NewConsumerSet constructs (but does not yet subscribe) a consumer set.
// Call Subscribe per topic, then Run to start the goroutines.
func NewConsumerSet(bootstrap string, codec *AvroCodec) *ConsumerSet {
	return &ConsumerSet{
		bootstrap: bootstrap,
		codec:     codec,
		events:    make(chan RawEvent, 100),
	}
}

// Events returns the read end of the unified event channel.
func (cs *ConsumerSet) Events() <-chan RawEvent { return cs.events }

// Subscribe creates one consumer for the topic under the given group id
// and starts a poll goroutine that writes RawEvent into cs.Events().
//
// Pass a unique group id per instance for topics where the engine wants
// the full fanout (events.*, broadcast, ring.*, session). Pass a shared
// group id for topics where work should split across the cluster
// (orders.validated).
func (cs *ConsumerSet) Subscribe(ctx context.Context, topic, groupID string) error {
	c, err := ck.NewConsumer(&ck.ConfigMap{
		"bootstrap.servers":  cs.bootstrap,
		"group.id":           groupID,
		"auto.offset.reset":  "earliest",
		"enable.auto.commit": true,
		"isolation.level":    "read_committed", // EOS_V2 compatibility
	})
	if err != nil {
		return fmt.Errorf("new consumer for %s: %w", topic, err)
	}
	if err := c.Subscribe(topic, nil); err != nil {
		c.Close()
		return fmt.Errorf("subscribe %s: %w", topic, err)
	}

	cs.mu.Lock()
	cs.consumers = append(cs.consumers, c)
	// Only the SHARED-group orders.validated consumer determines leadership.
	// The per-instance group consumer (rotr-engine-orders-<id>) sees all
	// partitions and would falsely flag every instance as leader.
	if topic == TopicOrdersValidated && groupID == SharedEngineGroup {
		cs.sharedConsumer = c
	}
	cs.mu.Unlock()

	cs.wg.Add(1)
	go cs.pollLoop(ctx, c, topic)
	return nil
}

// IsTurnLeader reports whether this instance currently owns partition 0
// of the orders.validated topic. Used to coordinate turn advancement
// across the 3-instance cluster — only the leader runs ProcessTurn.
//
// When the leader instance crashes, Kafka's consumer-group rebalance
// reassigns partition 0 to another instance, which becomes the new
// leader. This is the same mechanism spec §26 demo Scenario 3 relies on.
func (cs *ConsumerSet) IsTurnLeader() bool {
	cs.mu.Lock()
	c := cs.sharedConsumer
	cs.mu.Unlock()
	if c == nil {
		return false
	}
	assigned, err := c.Assignment()
	if err != nil {
		return false
	}
	for _, tp := range assigned {
		if tp.Topic != nil && *tp.Topic == TopicOrdersValidated && tp.Partition == 0 {
			return true
		}
	}
	return false
}

func (cs *ConsumerSet) pollLoop(ctx context.Context, c *ck.Consumer, topic string) {
	defer cs.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		msg, err := c.ReadMessage(500 * time.Millisecond)
		if err != nil {
			if kerr, ok := err.(ck.Error); ok && kerr.Code() == ck.ErrTimedOut {
				continue
			}
			log.Printf("consumer[%s] poll error: %v", topic, err)
			continue
		}

		// Decode on the consumer boundary so downstream packages deal in one
		// simple RawEvent shape instead of Kafka-specific message structs.
		key, kerr := cs.codec.DecodeKey(msg.Key)
		if kerr != nil {
			// Fall back to raw bytes as string — DLQ keys are plain Strings.
			key = string(msg.Key)
		}
		value, verr := cs.codec.DecodeValue(msg.Value)
		if verr != nil {
			log.Printf("consumer[%s] decode value: %v", topic, verr)
			continue
		}

		ev := RawEvent{
			Topic:     topic,
			Key:       key,
			Value:     value,
			Partition: msg.TopicPartition.Partition,
			Offset:    int64(msg.TopicPartition.Offset),
		}
		select {
		case <-ctx.Done():
			return
		case cs.events <- ev:
		}
	}
}

// Close stops every consumer goroutine and releases librdkafka resources.
// Must be called once shutdown begins to avoid librdkafka leaks.
func (cs *ConsumerSet) Close() {
	cs.wg.Wait()
	cs.mu.Lock()
	defer cs.mu.Unlock()
	for _, c := range cs.consumers {
		_ = c.Close()
	}
	close(cs.events)
}
