# Ring of the Middle Earth — Architecture Document

**Technology choice: Option B — Go + Kafka.**

We chose Go because the problem is naturally a set of concurrent, decoupled
event processors (consumers, an event router, a turn engine, two analysis
pipelines, SSE fan-out). Go's goroutines and channels express this directly,
and Kafka's consumer-group protocol gives us fault tolerance "for free" — the
application tier stays stateless while all authoritative state lives in the
messaging tier.

---

## 1. System Diagram

All running services, their connections, and the direction of data flow.

```mermaid
flowchart TB
    L["Browser A — Light Side"]
    D["Browser B — Dark Side"]
    NX["nginx :80<br/>static UI + load balancer (HTTP + SSE)"]

    G1["go-1 :8080"]
    G2["go-2 :8080"]
    G3["go-3 :8080"]

    ZK["ZooKeeper :2181"]
    K["Kafka cluster — kafka-1/2/3<br/>RF=3 · minISR=2"]
    SR["Schema Registry :8081"]
    T1["Streams Topology 1<br/>Order Validation"]
    T2["Streams Topology 2<br/>Route Risk Enrichment"]

    L --> NX
    D --> NX
    NX --> G1
    NX --> G2
    NX --> G3

    G1 <--> K
    G2 <--> K
    G3 <--> K

    ZK --- K
    K <--> T1
    K <--> T2

    G1 -.->|Avro| SR
    T1 -.-> SR
    T2 -.-> SR
```

Each Go instance produces to and consumes from Kafka independently (one
consumer group), so the three instances are interchangeable and stateless.
Exact HTTP verbs and per-topic flow are in the **Data flow** steps below and
the **Kafka Diagram** in §3.

**Data flow (one order, end to end):**

1. Browser → `nginx` → a Go instance: `POST /order` → produced to
   `game.orders.raw` (HTTP returns `202`).
2. Topology 1 consumes `game.orders.raw`, applies the 8 validation rules,
   and writes to `game.orders.validated` (valid) or `game.dlq` (invalid).
3. Topology 2 enriches `ASSIGN_ROUTE`/`REDIRECT_UNIT` records with
   `routeRiskScore` and re-emits to `game.orders.validated`.
4. The leader Go engine consumes `game.orders.validated`, runs the 13-step
   turn, and produces events to `game.events.*`, `game.broadcast`,
   `game.ring.position`, `game.ring.detection`.
5. Every Go instance consumes those topics to refresh its local cache and to
   fan out Server-Sent Events back to the browsers — with Ring Bearer
   information stripped for the Dark Side.

Source: [docker-compose.yml](docker-compose.yml), [nginx.conf](nginx.conf), spec §25.

---

## 2. Goroutine Map (Option B)

Every goroutine with its input/output channels, buffer capacities, and
termination condition. Values are taken directly from
[cmd/server/main.go](option-b/cmd/server/main.go) and the `internal/` packages.

```mermaid
flowchart TB
    C["KafkaConsumer goroutines<br/>(one per subscription)<br/>terminate: ctx cancel / Close()"]
    C -->|"Events() · cap 100"| R["EventRouter goroutine<br/>terminate: done"]

    R -->|"lightSSE 64 · darkSSE 64 (RB stripped)"| SSE
    R -->|"cacheUpd 64"| CU["cacheUpdater goroutine"]
    R -->|"engine 100 · trigger 8 · reset 8"| ENG

    CU --> CM["CacheManager goroutine<br/>updates 8 / patches 256 / reads 32<br/>deep-copy snapshots · terminate: done"]

    ENG["TurnProcessor / Engine goroutine<br/>leader-gated · terminate: done"]
    ENG -->|"Apply"| CM
    ENG -->|"produce events"| PROD["Kafka producers<br/>idempotent + transactional"]

    CM -->|"value-copy snapshot"| P1 & P2

    subgraph P1["Pipeline 1 — Route Risk (Light)"]
        direction LR
        P1D["Dispatcher"] -->|"buf 20"| P1W["4 workers"] --> P1A["Aggregator"]
    end
    subgraph P2["Pipeline 2 — Intercept (Dark)"]
        direction LR
        P2D["Dispatcher"] -->|"buf 30"| P2W["4 workers"] --> P2A["Aggregator"]
    end

    HTTP["HTTP server goroutine<br/>net/http · terminate: srv.Shutdown(ctx)"]
    HTTP --> SSE
    HTTP -->|"/analysis/* triggers"| P1 & P2

    SSE["SSEBroker + per-connection goroutines<br/>sub chan cap 32 · terminate: request ctx done"]
    SSE --> L["Light browsers"]
    SSE --> D["Dark browsers"]

    MAIN["main select-loop<br/>7 cases + ctx.Done<br/>terminate: SIGINT/SIGTERM"]
```

| Goroutine | Input | Output | Buffer | Termination |
|---|---|---|---|---|
| KafkaConsumer (per topic) | Kafka topics | `Events()` | 100 | `ctx` cancel / `Close()` |
| EventRouter | `Events()` | lightSSE, darkSSE, cacheUpd, engine, trigger, reset | 64/64/64/100/8/8 | `done` |
| CacheManager | updates, patches, reads | deep-copy snapshots | 8/256/32 | `done` |
| cacheUpdater | cacheUpd | `CacheManager.Patch` | — | channel close |
| Engine (TurnProcessor) | validatedCh, tickCh, triggerCh, resetCh | Kafka producers, `CacheManager.Apply` | — | `done` |
| Pipeline 1 workers (×4) | dispatcher buf 20 | unbuffered → aggregator | 20 | `ctx` timeout 2s / WaitGroup |
| Pipeline 2 workers (×4) | dispatcher buf 30 | unbuffered → aggregator | 30 | `ctx` timeout 2s / WaitGroup |
| SSE per-connection | broker sub chan | HTTP response stream | 32 | request `ctx` done |
| HTTP server | TCP listener | handlers → SSE / pipelines | — | `srv.Shutdown(ctx)` |
| main select-loop | 7 control channels | — | — | SIGINT/SIGTERM |

The Engine only advances a turn when it is the **leader** (owner of
partition 0 of `game.orders.validated`); other instances accumulate orders and
catch up from `game.session` + `WorldStateSnapshot`. See
[engine.go](option-b/internal/engine/engine.go),
[router.go](option-b/internal/router/router.go),
[cache/manager.go](option-b/internal/cache/manager.go),
[pipeline/route_risk.go](option-b/internal/pipeline/route_risk.go),
[pipeline/intercept.go](option-b/internal/pipeline/intercept.go).

---

## 3. Kafka Diagram

All 10 topics, producers, consumers, and the partition-key rationale.

```mermaid
flowchart LR
    GP["Go engine<br/>(HTTP + TurnProcessor)"]
    GC["Go consume side<br/>(EventRouter / cache / SSE)"]
    S1["Streams Topology 1<br/>Validation"]
    S2["Streams Topology 2<br/>Route Risk"]

    RAW["game.orders.raw"]
    VAL["game.orders.validated"]
    DLQ["game.dlq"]

    subgraph EV["State / event topics"]
        EVT["game.events.unit / region / path<br/>game.session"]
        OUT["game.broadcast<br/>game.ring.position<br/>game.ring.detection"]
    end

    GP -->|produce| RAW --> S1
    S1 -->|valid| VAL
    S1 -->|invalid| DLQ
    VAL -->|enrich| S2 --> VAL
    VAL -->|consume| GP

    GP -->|produce| EVT
    GP -->|produce| OUT
    EVT -->|"KTables"| S1
    EVT -->|"KTables"| S2
    EVT --> GC
    OUT --> GC
```

| Topic | Partition key | Parts | Cleanup | Producer | Consumer | Key rationale |
|---|---|---|---|---|---|---|
| game.orders.raw | playerId | 3 | delete 1h | Go handler | Topology 1 | Per-player ordering of submitted orders |
| game.orders.validated | unitId | 6 | delete 1h | Topology 1/2 | Go engine, Topology 2 | Per-unit ordering for validation/enrichment |
| game.events.unit | unitId | 6 | delete 7d | Go engine | Go (cache+SSE), Topo 1/2 | Co-partition with UnitKTable |
| game.events.region | regionId | 6 | delete 7d | Go engine | Go, Topo 1/2 | Co-partition with RegionKTable |
| game.events.path | pathId | 6 | delete 7d | Go engine | Go, Topo 1/2 | Co-partition with PathKTable |
| game.session | — | 1 | compact | Go engine | Go, Topology 1 | Single partition = one global turn counter; compacted = always latest |
| game.broadcast | — | 1 | delete 1h | Go engine | Go (both SSE) | Single partition = global snapshot/GameOver order |
| game.ring.position | — | 1 | delete 1h | Go engine | Go (Light SSE + cache) | Single partition; Light-only true region |
| game.ring.detection | playerId | 2 | delete 1h | Go engine | Go (Dark SSE) | Dark-only detection events |
| game.dlq | errorCode | 3 | delete 7d | Topology 1 | ops/inspection | Group rejected orders by error code |

**All 10 topics use replication factor 3 with `min.insync.replicas=2`**
(`KAFKA_DEFAULT_REPLICATION_FACTOR: 3` in [docker-compose.yml](docker-compose.yml)),
so any single broker can fail without data loss.

**Exactly-once GameOver (§13):** `GameOver` is produced by a dedicated
transactional producer (`enable.idempotence=true` + `transactional.id`) so it
appears exactly once on `game.broadcast` even across an engine crash/restart.
See [engine/txn.go](option-b/internal/engine/txn.go),
[kafka/producer.go](option-b/internal/kafka/producer.go).

**Schema evolution (§10):** `game.orders.validated-value` registers V1 (bare)
→ V2 (`+routeRiskScore`, nullable) → V3 (`+threatenedPaths[]/blockedPaths[]`),
all BACKWARD-compatible, so V1 consumers keep running while V2/V3 deploy. See
[kafka/register-schemas.sh](kafka/register-schemas.sh).

Topic config source: [docker-compose.yml](docker-compose.yml) `kafka-init`,
spec §9. Consumer grouping: [kafka/topics.go](option-b/internal/kafka/topics.go)
(`SharedGroupTopics` = rebalance-demo source; `PerInstanceTopics` = full
fan-out per instance).

### Topology 1 — Order Validation (§11)

Source `game.orders.raw` → sink `game.orders.validated` (valid) or
`game.dlq` (invalid). KTables: `TurnKTable` (←`game.session`),
`UnitKTable` (←`game.events.unit`), `PathKTable` (←`game.events.path`), plus
`RegionKTable` (←`game.events.region`) which we added beyond the spec's three
so rule 6 can check enemy control. The 8 validation rules, applied in order:

| # | Rule | Error code |
|---|---|---|
| 1 | `order.turn` ≠ current turn | WRONG_TURN |
| 2 | Unit not on submitting player's side | NOT_YOUR_UNIT |
| 3 | Ring Bearer route: next path is BLOCKED | PATH_BLOCKED |
| 4 | Ring Bearer route: path not in assigned route | INVALID_PATH |
| 5 | BlockPath/SearchPath: unit not at an endpoint region | UNIT_NOT_ADJACENT |
| 6 | AttackRegion: target not adjacent or not enemy-controlled | INVALID_TARGET |
| 7 | MaiaAbility: unit cooldown > 0 | ABILITY_ON_COOLDOWN |
| 8 | Same unitId appears more than once this turn | DUPLICATE_UNIT_ORDER |

See [OrderValidatorTransformer.java](kafka/streams/topology1/src/main/java/rotr/streams/topology1/OrderValidatorTransformer.java).

### Topology 2 — Route Risk Enrichment (§12)

Source `game.orders.validated`, filtered to `ASSIGN_ROUTE` / `REDIRECT_UNIT`.
KTables: `PathKTable`, `RegionKTable`, `UnitKTable` (Nazgul proximity). The
enriched record (`routeRiskScore` + `threatenedPaths[]` + `blockedPaths[]`) is
re-emitted to `game.orders.validated`:

```
routeRiskScore =
    sum(region.threatLevel       for each destination region in route)
  + sum(path.surveillanceLevel   for each path in route) * 3
  + count(THREATENED paths) * 2
  + count(BLOCKED paths)    * 5
  + nazgulProximityCount    * 2          # Nazgul within 2 graph hops of the route
```

A `routeRiskScore == null` filter prevents the re-emit from looping. See
[RouteRiskTransformer.java](kafka/streams/topology2/src/main/java/rotr/streams/topology2/RouteRiskTransformer.java).

---

## 4. Paradigm Justification

### Why Go + Kafka is well-suited to this problem

The game is a pipeline of independent event processors that must run
concurrently: many Kafka consumers, a single event router enforcing
information asymmetry, a turn engine, two analysis pipelines, and an SSE
fan-out. Goroutines + channels model each stage as a small sequential program
connected by typed queues, with back-pressure expressed as buffer capacity.
Fault tolerance is delegated entirely to Kafka's consumer-group protocol — the
three Go instances are interchangeable and stateless, so a crashed instance is
simply replaced by a rebalance. The single enforcement point for the Light/Dark
information split (the `EventRouter`) maps cleanly onto one goroutine with a
`switch` over topics.

### What is genuinely harder here than with Akka

Because state lives in the broker rather than in the process, **one consistent
writer** must own turn processing. We solve this with a leader (owner of
partition 0 of `game.orders.validated`), which is an extra mechanism Akka would
not need. Two related pains followed: **cross-topic event ordering** — the Ring
Bearer's true position must travel only on the Light-only `game.ring.position`
topic, never on the shared `game.events.unit`, so cache recovery has to merge
two independent topic streams; and **KTable/cache synchronisation** — every
instance rebuilds its local view from Kafka and must agree. In Akka, an actor
simply owns its own state, so none of this coordination is required.

### How Akka would solve the two hardest parts

1. **Turn processing / single writer:** a single `WorldStateActor` (optionally
   sharded by game id via cluster sharding) owns the world state and processes
   one message at a time. There is no leader election — the actor *is* the
   serialization point, and supervision restarts it with persisted state.
2. **Ring Bearer information hiding:** a dedicated `RingBearerActor` holds the
   true region and only ever replies to Light-side queries. Because actor state
   is never serialised to a shared log, the position can never leak through a
   shared topic — the isolation is structural rather than enforced by stripping.

---

## 5. Reflection

The part that surprised us most was how much of the difficulty in Option B was
not the game rules but the **distributed plumbing around them**. The combat,
detection, and turn-processing logic were largely a faithful translation of the
spec's formulas and the 13-step turn order, and they were straightforward to
unit-test without Kafka. What took real effort was making three stateless
instances agree on a single source of truth while keeping the Light/Dark
information split airtight.

The hardest concrete problem was **information leakage across topics**. Our
first design published every unit — including the Ring Bearer — to
`game.events.unit` with its real `currentRegion`, and that topic fans out to
both sides. The Dark Side could therefore reconstruct the Ring Bearer's
position from the raw event stream even though `GET /game/state` correctly
stripped it. Fixing this meant treating the true region as something that may
**never touch a shared topic** (spec §5.2): we now publish an empty region for
the Ring Bearer on `game.events.unit`, carry the true value only on the
Light-only `game.ring.position`, and reconcile it back into the cache (and into
the engine before each turn) from that single Light-only source. This also
forced us to think carefully about cross-topic ordering during recovery.

The second surprise was **leader election by partition ownership**. Without an
actor framework, we had to pick a single writer for turn processing; using
ownership of partition 0 of `game.orders.validated` works but couples turn
advancement to consumer-group assignment, which is subtle to reason about
during a rebalance.

Finally, the **CGO/librdkafka boundary** was an unexpected friction point: the
Kafka client requires CGO, so the production binary and the pure-Go unit tests
build differently, and `go test -race` needs a C toolchain.

If we redesigned, we would (1) implement a real `RingBearerKTable` Streams
state store as §26 describes, instead of approximating it with the Go
`LightView` plus `game.ring.position`, so recovery has one authoritative,
compacted source of truth; and (2) wire the main select-loop to the real data
path rather than keeping placeholder control channels, so the goroutine
topology in code matches the conceptual model exactly.

---

## Appendix — LLM Usage Log (§42)

> **Reconstructed from memory.** We did not keep contemporaneous logs, so the
> entries below are an honest after-the-fact reconstruction by each member of
> how they used AI tools — almost entirely to **understand concepts**, not to
> generate complete subsystems.

### Task ownership (4-person team)

| Member | Area owned |
|---|---|
| Muhammed | Kafka infrastructure: `docker-compose.yml`, topics, Avro schemas, Streams Topology 1 (validation) |
| AhmetMurat | Streams Topology 2 (route risk) + Go analysis Pipelines 1 & 2 |
| Nasrulla | Go engine: 13-step turn processing, combat, detection, win conditions |
| Amin | HTTP/SSE API, EventRouter, cache manager, UI, nginx/compose wiring |

### Usage log

| # | Member | Prompt (what was asked) | What was used | What was changed / rejected |
|---|---|---|---|---|
| 1 | Muhammed | "How do Kafka topic cleanup.policy=compact vs delete + retention work?" | Conceptual explanation only | Wrote the actual `kafka-init` config ourselves from spec §9 |
| 2 | Muhammed | "How does Confluent Schema Registry backward compatibility allow adding a nullable field?" | Understanding of V1→V2→V3 evolution | Authored the `.avsc` files and `register-schemas.sh` by hand |
| 3 | Muhammed | "Explain Kafka Streams global state stores vs co-partitioned KTables" | Decided to use global stores for the validators | Implemented `OrderValidatorTransformer` ourselves |
| 4 | AhmetMurat | "What is the or-done / context-cancellation pattern for Go worker pools?" | Pattern for pipeline cancellation + timeout | Wrote dispatcher/worker/aggregator code ourselves |
| 5 | AhmetMurat | "Clarify the routeRiskScore formula weighting in the spec" | Confirmed our reading of §12/§32 | Implemented the scoring directly from the spec |
| 6 | Nasrulla | "Explain BFS shortest-path on an unweighted graph in Go" | Used for detection range / graph distance | Wrote `graph.go` and the detection loop ourselves |
| 7 | Nasrulla | "How to drive unit behaviour from config instead of hardcoding IDs?" | Confirmed the config-field approach (B1) | Designed `UnitConfig`-driven logic ourselves; rejected any `if id == "..."` |
| 8 | Nasrulla | "Sanity-check our combat formula against the spec examples" | Verified terrain/fortify/leadership/indestructible cases | Combat code written by us; only cross-checked |
| 9 | Amin | "How do Server-Sent Events work with Go net/http and a Flusher?" | SSE handler structure | Wrote the broker + per-connection goroutines ourselves |
| 10 | Amin | "Best way to enforce a single information-hiding point in Go?" | Settled on one EventRouter goroutine | Implemented routing/stripping ourselves |
| 11 | all | "Audit the finished project against the spec, part by part" | Found the Ring Bearer SSE position leak (§5.2) | Verified each finding against the code before acting |
| 12 | all | "Fix the Ring Bearer position leak step by step" | The fix: empty region on `game.events.unit`, recover via `game.ring.position` | Reviewed every diff; kept the engine reconcile step |
| 13 | all | "Draft this architecture document from the real code" | Diagram structure + section scaffolding | Reflection + this log reconstructed/verified by us |
