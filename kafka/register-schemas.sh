#!/usr/bin/env bash
# Registers every Avro schema with Confluent Schema Registry under
# subject naming {topicName}-value (spec Section 10).
#
# Compatibility:
#   - game.orders.validated-value : BACKWARD (default). V1 registered first,
#     then V2 (adds nullable routeRiskScore). Live evolution demo (K3).
#   - Topics carrying multiple distinct record types are switched to
#     compatibility NONE before registration so that each record schema
#     can coexist as a separate version of the subject.
#
# Idempotent: re-running posts the same schemas; the Registry deduplicates.

set -euo pipefail

SR="${SCHEMA_REGISTRY_URL:-http://schema-registry:8081}"
# Schemas directory: override with SCHEMAS_DIR env, otherwise default to
# a sibling `schemas/` folder of this script.
DIR="${SCHEMAS_DIR:-$(cd "$(dirname "$0")/schemas" && pwd)}"

wait_for_sr() {
  echo "Waiting for Schema Registry at ${SR}..."
  for _ in $(seq 1 60); do
    if curl -sf "${SR}/subjects" >/dev/null; then
      echo "Schema Registry is up."
      return 0
    fi
    sleep 2
  done
  echo "Schema Registry did not become ready in time." >&2
  exit 1
}

set_compat() {
  local subject="$1"
  local level="$2"
  curl -sf -X PUT \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    --data "{\"compatibility\":\"${level}\"}" \
    "${SR}/config/${subject}" >/dev/null
  echo "  compatibility(${subject}) = ${level}"
}

register() {
  local subject="$1"
  local file="$2"
  local body
  body=$(jq -Rs '{schema: ., schemaType: "AVRO"}' < "${DIR}/${file}")
  local resp
  resp=$(curl -sf -X POST \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    --data "${body}" \
    "${SR}/subjects/${subject}/versions")
  local id
  id=$(echo "${resp}" | jq -r '.id')
  echo "  registered ${file} -> ${subject} (schema id=${id})"
}

register_string_key() {
  local subject="$1"
  curl -sf -X POST \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    --data '{"schema":"\"string\"","schemaType":"AVRO"}' \
    "${SR}/subjects/${subject}/versions" >/dev/null
  echo "  registered Avro string key -> ${subject}"
}

wait_for_sr

echo "Registering schemas..."

# Key subjects — every Go-side producer/consumer encodes keys as Avro
# primitive "string" (same as kafka-avro-console-producer + Streams'
# AvroStringSerde). Without these the Go engine fails on first publish.
for t in game.orders.raw game.orders.validated game.events.unit \
         game.events.region game.events.path game.session \
         game.broadcast game.ring.position game.ring.detection game.dlq; do
  register_string_key "${t}-key"
done

# Single-schema topics ------------------------------------------------------
register "game.orders.raw-value"      "OrderSubmitted.avsc"
register "game.ring.position-value"   "RingBearerMoved.avsc"
register "game.dlq-value"             "DLQEntry.avsc"

# game.session: SessionState only (log-compacted) ---------------------------
register "game.session-value"         "SessionState.avsc"

# game.events.unit carries both UnitMoved (event) and UnitSnapshot (state).
# UnitSnapshot is required so the UnitKTable in Topology 1 has full unit
# state (cooldown, side, currentRegion) — UnitMoved alone is insufficient.
set_compat "game.events.unit-value"     "NONE"
register   "game.events.unit-value"     "UnitMoved.avsc"
register   "game.events.unit-value"     "UnitSnapshot.avsc"
register   "game.events.unit-value"     "RouteComplete.avsc"
register   "game.events.unit-value"     "RouteBlocked.avsc"
register   "game.events.unit-value"     "RouteCompromised.avsc"

# Schema evolution demo: V1 → V2 → V3, all BACKWARD compatible -------------
# V1: bare order (no enrichment fields)
# V2: + routeRiskScore (Topology 2 score) — drives the §10 evolution demo
# V3: + threatenedPaths[] + blockedPaths[] (Topology 2 attachment per §12)
register "game.orders.validated-value" "OrderValidated-v1.avsc"
register "game.orders.validated-value" "OrderValidated.avsc"
register "game.orders.validated-value" "OrderValidated-v3.avsc"

# Multi-record-type topics: relax compatibility, then register each schema -
set_compat "game.events.region-value"   "NONE"
register   "game.events.region-value"   "RegionControlChanged.avsc"
register   "game.events.region-value"   "BattleResolved.avsc"
register   "game.events.region-value"   "RegionState.avsc"

set_compat "game.events.path-value"     "NONE"
register   "game.events.path-value"     "PathStatusChanged.avsc"
register   "game.events.path-value"     "PathCorrupted.avsc"
register   "game.events.path-value"     "PathState.avsc"

set_compat "game.broadcast-value"       "NONE"
register   "game.broadcast-value"       "WorldStateSnapshot.avsc"
register   "game.broadcast-value"       "GameOver.avsc"
register   "game.broadcast-value"       "TurnAdvanceRequest.avsc"
register   "game.broadcast-value"       "SessionReset.avsc"

set_compat "game.ring.detection-value"  "NONE"
register   "game.ring.detection-value"  "RingBearerDetected.avsc"
register   "game.ring.detection-value"  "RingBearerSpotted.avsc"

echo "All schemas registered."
