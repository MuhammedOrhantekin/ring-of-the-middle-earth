# Ring of the Middle Earth — Option B (Go) Implementation Plan

## Proje Özeti
Dağıtık, sıra-bazlı strateji oyunu. **Go + Kafka** mimarisi. 3 stateless Go instance, Kafka KTable state stores üzerinde çalışır. 12 fazda tamamlanır.

---

## Repository Yapısı

```
ring-of-the-middle-earth/
├── docker-compose.yml
├── Makefile
├── README.md
├── config/
│   ├── units.conf          ← 14 unit (Section 3.3)
│   └── map.conf            ← 22 region + 35 path
├── kafka/
│   ├── streams/            ← Topology 1 ve 2
│   └── schemas/            ← .avsc dosyaları
├── option-b/
│   ├── go.mod
│   ├── cmd/server/main.go
│   └── internal/
│       ├── config/         ← UnitConfig, MapConfig loader
│       ├── graph/          ← BFS, shortest path
│       ├── game/           ← combat, detection, turn, maia, units, paths
│       ├── kafka/          ← consumer, producer, router
│       ├── cache/          ← WorldStateCache
│       ├── pipeline/       ← pipeline1 (route risk), pipeline2 (intercept)
│       ├── api/            ← HTTP handlers, SSE
│       └── tests/
│           ├── combat_test.go
│           ├── router_test.go
│           ├── pipeline1_test.go
│           └── pipeline2_test.go
└── ui/
    ├── index.html
    ├── game.js
    └── style.css
```

---

## 3 Kişi İş Bölümü

| Kişi | Faz | Sorumluluk |
|------|-----|-----------|
| **A** | Faz 1-2-3 | Docker, Kafka infra, Avro şemaları, Topology 1 & 2 |
| **B** | Faz 4-5 | Game Engine (combat, detection, turn, maia), Kafka integration |
| **C** | Faz 6-7-8 | Goroutine mimarisi, HTTP API, SSE, Pipeline 1 & 2, UI |

> Faz 9-10-11-12 birlikte yapılır.

---

## ⚠️ Asla Yapılmaması Gerekenler

> [!CAUTION]
> `if unitId == "witch-king"` yazmak → Q&A'da direkt sıfır puan. Her zaman `config.Indestructible`, `config.DetectionRange` gibi config alanlarını kullan.

> [!CAUTION]
> Gandalf ve Saruman için ayrı order type oluşturmak → Her ikisi de `MaiaAbility` alır, config'e göre farklı efekt yaratır.

> [!CAUTION]
> `DarkView.RingBearerRegion`'a herhangi bir değer atamak → DAIMA `""` kalmalı. `go test -race` ile kontrol edilir.

> [!CAUTION]
> Select loop'ta eksik case bırakmak → 7 case eksiksiz olmalı, goroutine leak'e yol açar.

---

## Faz 1 — Altyapı ve Repo Kurulumu

### docker-compose.yml
```yaml
services:
  zookeeper:        # 1 node
  kafka-1:          # broker 1 (seed)
  kafka-2:          # broker 2
  kafka-3:          # broker 3
  schema-registry:  # Confluent 7.x
  go-1:             # Go instance 1
  go-2:             # Go instance 2
  go-3:             # Go instance 3
  nginx:            # load balancer
```

### 10 Kafka Topic (doğru config)
```
game.orders.raw       — partitions=3, replication=3, cleanup=delete, retention=1h
game.orders.validated — partitions=6, replication=3, cleanup=delete, retention=1h
game.events.unit      — partitions=6, replication=3, cleanup=delete, retention=7d
game.events.region    — partitions=6, replication=3, cleanup=delete, retention=7d
game.events.path      — partitions=6, replication=3, cleanup=delete, retention=7d
game.session          — partitions=1, replication=3, cleanup=compact
game.broadcast        — partitions=1, replication=3, cleanup=delete, retention=1h
game.ring.position    — partitions=1, replication=3, cleanup=delete, retention=1h
game.ring.detection   — partitions=2, replication=3, cleanup=delete, retention=1h
game.dlq              — partitions=3, replication=3, cleanup=delete, retention=7d
```

### Makefile
```makefile
up:   docker-compose up -d
down: docker-compose down
test: cd option-b && go test ./...
```

---

## Faz 2 — Avro Şemaları

### kafka/schemas/ altında 12 .avsc dosyası
Her şema için `{topicName}-value` subject adı kullanılır.

**Schema Evolution (Kritik — K3 kriteri):**
- `OrderValidated` V1: `playerId, unitId, orderType, payload, turn, timestamp`
- `OrderValidated` V2: + `routeRiskScore` (nullable int, default: null)
- V2 deploy edilirken V1 consumer'lar hata vermemeli (backward compatible)

---

## Faz 3 — Kafka Streams Topologies

### Topology 1 — Order Validation
**Source:** `game.orders.raw` → **Sinks:** `game.orders.validated` ve `game.dlq`

KTables:
- `TurnKTable` ← `game.session`
- `UnitKTable` ← `game.events.unit`
- `PathKTable` ← `game.events.path`

8 kural (sırayla kontrol):
```
1. order.turn != currentTurn     → WRONG_TURN
2. unit.side != player.side      → NOT_YOUR_UNIT
3. RingBearer next path BLOCKED  → PATH_BLOCKED
4. path not in assigned route    → INVALID_PATH
5. BlockPath/Search: not adjacent→ UNIT_NOT_ADJACENT
6. Attack: not adjacent/enemy    → INVALID_TARGET
7. MaiaAbility: cooldown > 0     → ABILITY_ON_COOLDOWN
8. Same unitId twice             → DUPLICATE_UNIT_ORDER
```

### Topology 2 — Route Risk Enrichment
```
routeRiskScore =
    sum(region.threatLevel)
  + sum(path.surveillanceLevel) * 3
  + count(THREATENED paths) * 2
  + count(BLOCKED paths) * 5
  + nazgulProximityCount * 2
```
nazgulProximityCount = 2 graph hop içinde Nazgul sayısı (UnitKTable)

---

## Faz 4 — Go Game Engine Core

### internal/config/loader.go
```go
type UnitConfig struct { ... }  // section 3.3 ile AYNI
func LoadUnits(path string) map[string]UnitConfig
func LoadMap(path string) ([]Region, []Path)
```

### internal/graph/graph.go
```go
func BFS(from, to string) int                    // shortest path (turns)
func WithinHops(region string, hops int) []string // proximity
func VerifyRoute4Routes()                         // 4 canonical routes BFS check
```

### internal/game/combat.go
```go
func ResolveCombat(attackers, defenders []UnitState, region Region) CombatResult
// terrain bonus, fortify bonus, leadership, ignoresFortress — HEPSI config'den
```

### internal/game/detection.go
```go
func RunDetection(units map[string]UnitState, rb RingBearerState, turn int) DetectionResult
// Sauron passive: config.Maia + config.StartRegion == "mordor" kontrolü
// hidden-until-turn: turn <= 3 ise suppress
```

### internal/game/turn.go
```go
func ProcessTurn(state WorldState, orders []ValidatedOrder) (WorldState, []Event)
// 13 adım FIXED ORDER — Section 6
```

### internal/game/maia.go
```go
func DispatchMaiaAbility(unit UnitConfig, order MaiaAbilityOrder, paths map[string]PathState) ([]Event, error)
// config.ID ile switch değil — config.MaiaAbilityPaths boşsa Sauron, dolu ise Saruman, cooldown=3 ise Gandalf
```

---

## Faz 5 — Kafka Integration

### internal/kafka/router.go (Kritik!)
```go
func (r *EventRouter) Route(event Event) {
    switch event.Topic {
    case "game.ring.position":
        r.lightSideSSECh <- event           // SADECE Light Side
    case "game.ring.detection":
        r.darkSideSSECh <- event            // SADECE Dark Side
    case "game.broadcast":
        r.lightSideSSECh <- event
        r.darkSideSSECh <- stripRingBearer(event)  // RB konumu sil
    default:
        r.lightSideSSECh <- event
        r.darkSideSSECh <- event
    }
}
```

### internal/cache/world_state.go
```go
type DarkSideView struct {
    RingBearerRegion   string  // ALWAYS "" — ASLA değiştirme!
    LastDetectedRegion string
    LastDetectedTurn   int
}
```

### internal/kafka/producer.go
```go
// GameOver için:
cfg.Set("enable.idempotence", "true")
cfg.Set("acks", "all")
// EOS (Exactly-Once Semantics) garantisi
```

---

## Faz 6 — Goroutine Mimarisi + Select Loop

```go
// cmd/server/main.go
func main() {
    // Goroutine'leri başlat
    go runKafkaConsumers(topics, eventCh)
    go runEventRouter(eventCh, lightSSECh, darkSSECh, cacheUpdateCh, engineCh)
    go runCacheManager(cacheUpdateCh, cacheQueryCh)
    go runTurnProcessor(engineCh, producer)
    go runPipeline1(routeReqCh, cacheQueryCh, routeResultCh)
    go runPipeline2(interceptReqCh, cacheQueryCh, interceptResultCh)
    go runHTTPServer(addr, ...)

    // Ana select loop — 7 case
    for {
        select {
        case msg  := <-kafkaConsumerCh:    // Kafka mesajı
        case conn := <-newConnectionCh:    // Yeni SSE bağlantısı
        case disc := <-disconnectCh:       // Bağlantı kesilmesi
        case req  := <-analysisRequestCh: // Analysis isteği
        case snap := <-cacheUpdateCh:      // Cache güncelleme
        case tick := <-time.After(60 * time.Second): // Tur saati
        case sig  := <-signalCh:           // OS sinyali (graceful shutdown)
        }
    }
}
```

---

## Faz 7 — HTTP API

Tüm endpoint'ler `option-b/internal/api/handlers.go` altında:

| Endpoint | Method | Notlar |
|----------|--------|--------|
| `/game/start` | POST | `{"mode":"HVH"}` |
| `/order` | POST | → `game.orders.raw`, 202 dön |
| `/game/state` | GET | Dark Side için RB stripped |
| `/orders/available` | GET | `?unitId=X&playerId=Y` |
| `/analysis/routes` | GET | Light Side only → Pipeline 1 |
| `/analysis/intercept` | GET | Dark Side only → Pipeline 2 |
| `/events` | GET | SSE stream |
| `/health` | GET | 200/503 |

---

## Faz 8 — Pipeline'lar

### Pipeline 1 — Route Risk (Light Side)
```
Dispatcher → buffered ch (cap=20) → 4 workers → unbuffered ch → Aggregator → Deliverer
```
- Tetikleyici: `GET /analysis/routes` veya `RouteCompromised` eventi
- `context.WithTimeout(ctx, 2*time.Second)` → partial result dön
- `sync.WaitGroup` her stage sınırında

### Pipeline 2 — Interception (Dark Side)
```
Dispatcher → buffered ch (cap=30) → 4 workers → unbuffered ch → Aggregator → Deliverer
```
- Her worker 1 (Nazgul, route-candidate) pair'i işler
- `interceptWindow = rbTurnsToReach - turnsToIntercept`
- `score = interceptWindow >= 0 ? 1.0 - (turns/len) : 0.0`

---

## Faz 9 — Fault Tolerance

- 3 Go instance aynı consumer group'ta
- Partition rebalance: `go-2` durursa `go-1` ve `go-3` devralır
- `go-2` yeniden başlayınca Kafka'dan partition'larını replay ederek KTable'ı yeniden oluşturur
- Demo: `docker stop go-2` → log'larda rebalance gör → `docker start go-2` → recovery gör

---

## Faz 10 — UI

- **index.html**: 22 bölge harita görselleştirme (SVG veya Canvas)
- **game.js**: 
  - `EventSource('/events')` ile SSE dinleme
  - Emir gönderme (fetch POST /order)
  - Harita güncellemesi
  - Analysis panelleri
- Light Side'da Ring Bearer konumu görünür, Dark Side'da görünmez

---

## Faz 11 — Unit Testler

```bash
# Docker gerektirmeden çalışmalı
cd option-b && go test ./...

# Race condition testi (B7 kriteri)
go test -race ./internal/kafka/...
```

| Dosya | Case Sayısı | Kriter |
|-------|-------------|--------|
| `combat_test.go` | 6 | B3 |
| `router_test.go` | 3 (-race) | B7 |
| `pipeline1_test.go` | 2 | B8 |
| `pipeline2_test.go` | 2 | B8 |

---

## Faz 12 — Demo + Doküman Hazırlığı

### Demo Senaryoları
1. **Senaryo 1 (5 dk):** Ring Bearer watchtop'a → Witch-King bree'ye → turn end → Dark Side `RING_BEARER_DETECTED` alır, Light Side almaz
2. **Senaryo 2 (5 dk):** Gandalf MaiaAbility (BLOCKED path → TEMPORARILY_OPEN) → Saruman MaiaAbility (PathCorrupted, kalıcı) → 2 tur sonra Gandalf path BLOCKED'a döner
3. **Senaryo 3 (5 dk):** `docker stop go-2` → rebalance → game devam → `docker start go-2` → recovery → DestroyRing, engine öldür, restart → GameOver tam 1 kez

### Mimari Doküman (PDF)
1. Sistem diyagramı (tüm servisler + data flow)
2. Goroutine haritası (her goroutine, channel, buffer capacity)
3. Kafka diyagramı (10 topic, producer/consumer, partition key rationale)
4. Paradigm gerekçesi (3 soru yanıtı)
5. Reflection (min 300 kelime)
6. LLM kullanım logu (Appendix)

### Q&A Hazırlık (8 Soru)
1. Witch-King detection range → `config.DetectionRange` göster, "witch-king" string'i yok
2. Gandalf/Saruman MaiaAbility dispatch → config field'ı göster
3. FellowshipGuard at Lothlórien → Nazgul BlockPath fail → neden?
4. Ring Bearer Dark Side response'ta nasıl siliniyor → `stripRingBearer()` göster
5. Sauron'un Eye etkisi nerede apply ediliyor → `detection.go` passive logic
6. Go instance crash → KTable recovery → Kafka partition replay
7. `game.session` log compaction vs `game.broadcast` delete → restart sonrası recovery
8. Select loop 7 case → goroutine leak yok → pprof göster

---

## Verification Plan

### Automated Tests
```bash
# Tüm unit testler (Docker yok)
cd option-b && go test ./...

# Race condition check
cd option-b && go test -race ./internal/kafka/...

# Kafka topic config doğrulama
kafka-topics.sh --bootstrap-server localhost:9092 --describe

# Schema Registry kontrol
curl http://localhost:8081/subjects

# GameOver exactly-once
kafka-console-consumer --bootstrap-server localhost:9092 --topic game.broadcast --from-beginning
```

### Manuel Demo Testleri
1. `make up` → tüm servisler ayağa kalksın
2. `make test` → Docker gerektirmeden tüm testler geçsin
3. 3 demo senaryosu prova edilsin (instructor kontrolünde)
