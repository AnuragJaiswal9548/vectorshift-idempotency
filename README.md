# Idempotency middleware

A small, stdlib-only Go middleware that makes `POST` endpoint retries safe on one process.

## Run

```sh
go test -race ./...
go run ./example
curl -i -X POST http://localhost:8080/orders -H "Idempotency-Key: order-123" -d '{"item":"coffee"}'
```

Repeat the final command, including while the first is still running. The handler executes once and the response is replayed.

## Use

```go
mux.Handle("POST /orders", idempotency.Middleware(1000, 3600)(createOrder))
```

The arguments are maximum completed entries and TTL in seconds. Requests without `Idempotency-Key` pass through normally.

If every configured entry is currently in flight, a request with a new key receives `503 Service Unavailable`. Retried requests with an existing key still wait for and replay that request's result.
