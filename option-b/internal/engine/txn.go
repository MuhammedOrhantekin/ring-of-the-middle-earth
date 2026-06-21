package engine

import (
	"time"

	"ring-of-the-middle-earth/internal/game"
	"ring-of-the-middle-earth/internal/kafka"
)

// EmitGameOver wraps the GameOver publish in a Kafka transaction so
// the event appears exactly once on game.broadcast even if the engine
// crashes mid-emit (spec §13 + K6 rubric).
//
// Producer is already configured with enable.idempotence=true,
// acks=all, and a transactional.id (see kafka.NewProducer). The wrapper
// BeginTransaction/CommitTransaction ensures atomic visibility.
func EmitGameOver(p kafka.ProducerAPI, ev game.GameOverEvent) error {
	rec := map[string]any{
		"winner":    ev.Winner,
		"cause":     ev.Cause,
		"turn":      ev.Turn,
		"timestamp": time.Now().UnixMilli(),
	}
	return p.WithTransaction(func() error {
		return p.ProduceAs(kafka.TopicBroadcast, "GameOver", "game-over", rec)
	})
}
