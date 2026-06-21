FROM golang:1.22-alpine AS builder
# confluent-kafka-go bundles librdkafka but still needs CGo + a C
# compiler. musl-dev provides headers + libc for static linking.
RUN apk add --no-cache gcc musl-dev pkgconfig
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# CGO_ENABLED=1 (default) so the consumer/producer files build.
# tag "musl" tells confluent-kafka-go to use its musl-compatible bundle.
RUN go build -tags musl -o /app/server ./cmd/server

FROM alpine:3.19
# Runtime image stays small; libc6-compat satisfies librdkafka runtime needs.
RUN apk add --no-cache libc6-compat
WORKDIR /app
COPY --from=builder /app/server .
EXPOSE 8080
ENTRYPOINT ["./server"]
