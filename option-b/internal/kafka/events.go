package kafka

// RawEvent is the deserialised Avro record handed to the EventRouter.
// Key is a Go string (Avro primitive "string" decoded). Value is the
// generic Avro record converted to a Go map for type-flexible handling
// downstream — strip logic and snapshot consumers all read field names.
type RawEvent struct {
	Topic     string
	Key       string
	Value     map[string]any
	Partition int32
	Offset    int64
}
