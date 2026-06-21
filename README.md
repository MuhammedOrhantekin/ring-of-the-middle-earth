# Ring of the Middle Earth

**Technology choice: Option B — Go + Kafka.**

A browser-based, turn-based strategy game backed by a distributed system:
three stateless Go engine instances behind nginx, with all authoritative
state held in Kafka (KTable state stores + event topics). See
[ARCHITECTURE.md](ARCHITECTURE.md) for the full design.

## Run

```bash
# Start the entire system (3 Kafka brokers, Schema Registry, both Streams
# topologies, 3 Go instances, nginx). UI served at http://localhost:80
docker compose up --build
```

## Test

```bash
# Unit tests — no Docker or Kafka required.
cd option-b && go test ./...

# Information-asymmetry tests with the race detector (requires CGO):
cd option-b && CGO_ENABLED=1 go test -race ./tests/
```

## Architecture document (PDF)

The architecture document source is [ARCHITECTURE.md](ARCHITECTURE.md) (with
Mermaid diagrams). Generate the required PDF with either:

```bash
# Option 1 — pandoc with a mermaid filter
pandoc ARCHITECTURE.md -o architecture.pdf --filter mermaid-filter

# Option 2 — VS Code: open ARCHITECTURE.md and run the
# "Markdown PDF: Export (pdf)" command (Markdown PDF extension renders Mermaid).
```

Place the resulting `architecture.pdf` in this repository root for submission.
