package kafka

// SharedEngineGroup is the consumer group name used by all engine instances
// for partition-split topics (orders.validated). The instance owning
// partition 0 in this group is the turn-advancing leader.
const SharedEngineGroup = "rotr-engine"

// All 10 game topics (spec Part 2 §9).
const (
	TopicOrdersRaw       = "game.orders.raw"
	TopicOrdersValidated = "game.orders.validated"
	TopicEventsUnit      = "game.events.unit"
	TopicEventsRegion    = "game.events.region"
	TopicEventsPath      = "game.events.path"
	TopicSession         = "game.session"
	TopicBroadcast       = "game.broadcast"
	TopicRingPosition    = "game.ring.position"
	TopicRingDetection   = "game.ring.detection"
	TopicDLQ             = "game.dlq"
)

// AllConsumeTopics lists topics the engine subscribes to.
//   - orders.validated → engine processes turn
//   - events.*, broadcast, ring.* → each instance keeps its own cache + feeds SSE
//   - session → currentTurn updates
func AllConsumeTopics() []string {
	return []string{
		TopicOrdersValidated,
		TopicEventsUnit,
		TopicEventsRegion,
		TopicEventsPath,
		TopicSession,
		TopicBroadcast,
		TopicRingPosition,
		TopicRingDetection,
	}
}

// SharedGroupTopics: topics where work is split across all engine instances
// (single consumer group → partitions rebalance on instance failure).
// Spec §26 demo Scenario 3 watches the rebalance happen on this group.
func SharedGroupTopics() []string {
	return []string{TopicOrdersValidated}
}

// PerInstanceTopics: each engine instance maintains its own view; uses a
// unique consumer group per instance so every record fans out to all three.
func PerInstanceTopics() []string {
	return []string{
		TopicEventsUnit,
		TopicEventsRegion,
		TopicEventsPath,
		TopicSession,
		TopicBroadcast,
		TopicRingPosition,
		TopicRingDetection,
	}
}
