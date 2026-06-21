package kafka

import "time"

// ProducerAPI is the producer surface engine/api code depends on. The
// concrete *Producer (CGo / librdkafka) implements it; tests and
// non-CGo builds can supply a stub. Keeping the interface here lets
// the rest of the codebase compile without CGo.
type ProducerAPI interface {
	Produce(topic, key string, value map[string]any) error
	ProduceAs(topic, schemaName, key string, value map[string]any) error
	WithTransaction(fn func() error) error
	Flush(timeout time.Duration) int
	Close()
}
