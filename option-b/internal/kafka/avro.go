package kafka

import (
	"encoding/binary"
	"fmt"
	"sync"

	"github.com/hamba/avro/v2"
	"github.com/riferrei/srclient"
)

// AvroCodec handles Confluent wire-format Avro records: the 5-byte
// envelope (magic byte 0x00 + 4-byte schema id) wrapping the Avro body.
//
// All key serialization uses Avro primitive "string" so the Go engine
// reads/writes the same binary layout that kafka-avro-console-producer
// and Kafka Streams use (Part 2 AvroStringSerde).
type AvroCodec struct {
	sr *srclient.SchemaRegistryClient

	// Cache of subject -> latest schema id used for SERIALIZATION.
	// (Deserialization always reads the id embedded in the message.)
	mu              sync.RWMutex
	latestBySubject map[string]*srclient.Schema
}

func NewAvroCodec(schemaRegistryURL string) *AvroCodec {
	// srclient also caches by id; latestBySubject below avoids repeated
	// "latest subject" lookups on hot publish paths.
	c := srclient.CreateSchemaRegistryClient(schemaRegistryURL)
	c.CachingEnabled(true)
	return &AvroCodec{
		sr:              c,
		latestBySubject: make(map[string]*srclient.Schema),
	}
}

// latestForSubject returns the schema registered under the given subject
// and caches it locally so repeated calls don't hit the registry.
func (a *AvroCodec) latestForSubject(subject string) (*srclient.Schema, error) {
	a.mu.RLock()
	if s, ok := a.latestBySubject[subject]; ok {
		a.mu.RUnlock()
		return s, nil
	}
	a.mu.RUnlock()

	s, err := a.sr.GetLatestSchema(subject)
	if err != nil {
		return nil, fmt.Errorf("get latest schema for %q: %w", subject, err)
	}
	a.mu.Lock()
	a.latestBySubject[subject] = s
	a.mu.Unlock()
	return s, nil
}

// EncodeKey serializes a Go string under the {topic}-key subject using
// Avro primitive "string".
func (a *AvroCodec) EncodeKey(topic, key string) ([]byte, error) {
	s, err := a.latestForSubject(topic + "-key")
	if err != nil {
		return nil, err
	}
	parsed, err := avro.Parse(s.Schema())
	if err != nil {
		return nil, fmt.Errorf("parse key schema %d: %w", s.ID(), err)
	}
	body, err := avro.Marshal(parsed, key)
	if err != nil {
		return nil, fmt.Errorf("marshal key: %w", err)
	}
	return wireFormat(s.ID(), body), nil
}

// EncodeValue serializes a Go map under the {topic}-value subject using
// the latest registered schema. Use this for single-schema topics; for
// multi-schema topics (broadcast, events.*) prefer EncodeValueAs.
func (a *AvroCodec) EncodeValue(topic string, value map[string]any) ([]byte, error) {
	s, err := a.latestForSubject(topic + "-value")
	if err != nil {
		return nil, err
	}
	parsed, err := avro.Parse(s.Schema())
	if err != nil {
		return nil, fmt.Errorf("parse value schema %d: %w", s.ID(), err)
	}
	body, err := avro.Marshal(parsed, value)
	if err != nil {
		return nil, fmt.Errorf("marshal value: %w", err)
	}
	return wireFormat(s.ID(), body), nil
}

// EncodeValueAs serializes using the schema whose record name matches
// schemaName in the {topic}-value subject. Required for topics that
// carry multiple record types (broadcast → WorldStateSnapshot vs
// GameOver, events.unit → UnitSnapshot vs UnitMoved, etc.).
func (a *AvroCodec) EncodeValueAs(topic, schemaName string, value map[string]any) ([]byte, error) {
	s, err := a.schemaByName(topic+"-value", schemaName)
	if err != nil {
		return nil, err
	}
	parsed, err := avro.Parse(s.Schema())
	if err != nil {
		return nil, fmt.Errorf("parse value schema %d (%s): %w", s.ID(), schemaName, err)
	}
	body, err := avro.Marshal(parsed, value)
	if err != nil {
		return nil, fmt.Errorf("marshal %s: %w", schemaName, err)
	}
	return wireFormat(s.ID(), body), nil
}

// schemaByName walks every version of subject looking for a record
// schema whose name equals the requested one. Cached by (subject, name).
func (a *AvroCodec) schemaByName(subject, name string) (*srclient.Schema, error) {
	cacheKey := subject + "|" + name
	a.mu.RLock()
	if s, ok := a.latestBySubject[cacheKey]; ok {
		a.mu.RUnlock()
		return s, nil
	}
	a.mu.RUnlock()

	versions, err := a.sr.GetSchemaVersions(subject)
	if err != nil {
		return nil, fmt.Errorf("list versions for %q: %w", subject, err)
	}
	// Walk newest → oldest so the most recent matching schema wins.
	for i := len(versions) - 1; i >= 0; i-- {
		s, err := a.sr.GetSchemaByVersion(subject, versions[i])
		if err != nil {
			continue
		}
		parsed, err := avro.Parse(s.Schema())
		if err != nil {
			continue
		}
		if rec, ok := parsed.(*avro.RecordSchema); ok && rec.Name() == name {
			a.mu.Lock()
			a.latestBySubject[cacheKey] = s
			a.mu.Unlock()
			return s, nil
		}
	}
	return nil, fmt.Errorf("no schema named %q under subject %q", name, subject)
}

// DecodeKey reads a Confluent-framed Avro string key into a Go string.
func (a *AvroCodec) DecodeKey(bytes []byte) (string, error) {
	schemaID, body, err := stripWireFormat(bytes)
	if err != nil {
		return "", err
	}
	s, err := a.sr.GetSchema(schemaID)
	if err != nil {
		return "", fmt.Errorf("fetch key schema %d: %w", schemaID, err)
	}
	parsed, err := avro.Parse(s.Schema())
	if err != nil {
		return "", fmt.Errorf("parse key schema %d: %w", schemaID, err)
	}
	var out string
	if err := avro.Unmarshal(parsed, body, &out); err != nil {
		return "", fmt.Errorf("unmarshal key: %w", err)
	}
	return out, nil
}

// DecodeValue reads a Confluent-framed Avro record into a Go map.
func (a *AvroCodec) DecodeValue(bytes []byte) (map[string]any, error) {
	// Consumers do not need generated Avro classes; a generic map keeps the
	// router and cache updater independent of each record type.
	schemaID, body, err := stripWireFormat(bytes)
	if err != nil {
		return nil, err
	}
	s, err := a.sr.GetSchema(schemaID)
	if err != nil {
		return nil, fmt.Errorf("fetch value schema %d: %w", schemaID, err)
	}
	parsed, err := avro.Parse(s.Schema())
	if err != nil {
		return nil, fmt.Errorf("parse value schema %d: %w", schemaID, err)
	}
	out := make(map[string]any)
	if err := avro.Unmarshal(parsed, body, &out); err != nil {
		return nil, fmt.Errorf("unmarshal value: %w", err)
	}
	return out, nil
}

// wireFormat prepends Confluent's 5-byte envelope to the Avro body:
//
//	[0x00][4 bytes big-endian schema id][avro body...]
func wireFormat(schemaID int, body []byte) []byte {
	out := make([]byte, 5+len(body))
	out[0] = 0x00
	binary.BigEndian.PutUint32(out[1:5], uint32(schemaID))
	copy(out[5:], body)
	return out
}

// stripWireFormat removes Confluent's 5-byte envelope and returns the
// embedded schema id and the raw Avro body.
func stripWireFormat(bytes []byte) (int, []byte, error) {
	if len(bytes) < 5 {
		return 0, nil, fmt.Errorf("avro message too short: %d bytes", len(bytes))
	}
	if bytes[0] != 0x00 {
		return 0, nil, fmt.Errorf("unexpected magic byte 0x%02x", bytes[0])
	}
	id := int(binary.BigEndian.Uint32(bytes[1:5]))
	return id, bytes[5:], nil
}
