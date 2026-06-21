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

// Producer wraps a transactional librdkafka producer.
//
// All produces use idempotence + acks=all per spec §13. Records that
// require exactly-once or atomic visibility semantics go through
// WithTransaction so they survive engine crashes — Demo Scenario 3 / K6.
type Producer struct {
	p     *ck.Producer
	codec *AvroCodec
	txID  string
	txMu  sync.Mutex

	inTxn bool
}

// NewProducer creates an idempotent (non-transactional) producer used
// for ordinary records: snapshots, per-turn events, orders.
//
// Spec §13 requires enable.idempotence=true; combined with acks=all
// this gives at-least-once-with-dedup semantics. Records that need
// exactly-once across crash boundaries (GameOver) go through a
// separate transactional producer — see NewTxnProducer.
func NewProducer(bootstrap string, codec *AvroCodec) (*Producer, error) {
	p, err := ck.NewProducer(&ck.ConfigMap{
		"bootstrap.servers":  bootstrap,
		"enable.idempotence": true,
		"acks":               "all",
		"compression.type":   "lz4",
	})
	if err != nil {
		return nil, fmt.Errorf("new producer: %w", err)
	}
	prod := &Producer{p: p, codec: codec}
	go prod.drainDeliveryReports()
	return prod, nil
}

// NewTxnProducer creates a transactional producer keyed by
// transactionalID (typically "{INSTANCE_ID}-tx"). Every Produce call
// MUST be wrapped in WithTransaction; this producer is reserved for
// GameOver per spec §13 / K6 — exactly-once across engine restarts.
func NewTxnProducer(bootstrap, transactionalID string, codec *AvroCodec) (*Producer, error) {
	p, err := ck.NewProducer(&ck.ConfigMap{
		"bootstrap.servers":  bootstrap,
		"enable.idempotence": true,
		"acks":               "all",
		"transactional.id":   transactionalID,
		"compression.type":   "lz4",
	})
	if err != nil {
		return nil, fmt.Errorf("new txn producer: %w", err)
	}
	if err := p.InitTransactions(context.Background()); err != nil {
		p.Close()
		return nil, fmt.Errorf("init transactions: %w", err)
	}
	prod := &Producer{p: p, codec: codec, txID: transactionalID}
	go prod.drainDeliveryReports()
	return prod, nil
}

// Produce sends a single record asynchronously using the topic's
// latest value schema. Suitable for single-schema topics.
func (p *Producer) Produce(topic, key string, value map[string]any) error {
	vb, err := p.codec.EncodeValue(topic, value)
	if err != nil {
		return fmt.Errorf("encode value: %w", err)
	}
	return p.send(topic, key, vb)
}

// ProduceAs sends a record encoded under the named schema. Required for
// topics that carry multiple record types (broadcast, events.*).
func (p *Producer) ProduceAs(topic, schemaName, key string, value map[string]any) error {
	vb, err := p.codec.EncodeValueAs(topic, schemaName, value)
	if err != nil {
		return fmt.Errorf("encode %s: %w", schemaName, err)
	}
	return p.send(topic, key, vb)
}

func (p *Producer) send(topic, key string, value []byte) error {
	// Keys are Avro strings as well, not plain UTF-8, because the Streams
	// topologies read/write the same Schema Registry-backed key subjects.
	kb, err := p.codec.EncodeKey(topic, key)
	if err != nil {
		return fmt.Errorf("encode key: %w", err)
	}
	t := topic
	msg := &ck.Message{
		TopicPartition: ck.TopicPartition{Topic: &t, Partition: ck.PartitionAny},
		Key:            kb,
		Value:          value,
	}
	return p.p.Produce(msg, nil)
}

// WithTransaction runs fn inside a Kafka transaction. If fn returns
// non-nil the transaction is aborted; otherwise it is committed.
// Used for GameOver (spec §13, K6).
func (p *Producer) WithTransaction(fn func() error) error {
	p.txMu.Lock()
	defer p.txMu.Unlock()

	if err := p.p.BeginTransaction(); err != nil {
		return fmt.Errorf("begin txn: %w", err)
	}
	p.inTxn = true
	defer func() { p.inTxn = false }()

	if err := fn(); err != nil {
		if abortErr := p.p.AbortTransaction(context.Background()); abortErr != nil {
			log.Printf("abort transaction: %v", abortErr)
		}
		return err
	}
	if err := p.p.CommitTransaction(context.Background()); err != nil {
		return fmt.Errorf("commit txn: %w", err)
	}
	return nil
}

// Flush blocks until outstanding messages are acked (or the timeout
// elapses). Used during graceful shutdown.
func (p *Producer) Flush(timeout time.Duration) int {
	return p.p.Flush(int(timeout.Milliseconds()))
}

// Close flushes outstanding messages and closes the underlying producer.
func (p *Producer) Close() {
	p.p.Flush(5000)
	p.p.Close()
}

func (p *Producer) drainDeliveryReports() {
	// librdkafka requires delivery reports to be drained; otherwise the
	// internal queue can fill even when Produce calls return nil.
	for e := range p.p.Events() {
		if m, ok := e.(*ck.Message); ok && m.TopicPartition.Error != nil {
			log.Printf("delivery failed: %v", m.TopicPartition.Error)
		}
	}
}
