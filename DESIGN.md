# Design notes

## Semantics

- A request without `Idempotency-Key` is passed directly to the handler.
- A key identifies `method + URL path + SHA-256(body)`. Reusing it for another body or route returns `409 Conflict` and does not call the handler.
- The first matching request runs the handler. Matching retries that arrive while it runs wait, then receive the recorded response.
- Successful responses and `4xx` client errors are stored and replayed. `5xx` responses and panics are returned to current waiters but removed from the store, so a later retry executes again.
- Completed entries expire after the configured TTL. When capacity is reached, the oldest completed entry is removed. In-flight work is never evicted; if every slot is in flight, a new unique key receives `503 Service Unavailable` rather than allowing memory growth beyond the configured limit.

## Concurrency

One mutex protects the map and each entry's state. The first request owns an entry; duplicates wait on its `done` channel. The owner records the response, updates the entry, and closes that channel while holding the same mutex. This prevents duplicate handler execution and is safe under `go test -race`.

## Rejected alternatives

**Return immediately while work is in progress.** Returning `202` or `409` to concurrent duplicates avoids waiting but forces callers to invent another polling contract. Waiting gives each retry the same coherent response.

**Use the key alone as request identity.** That could silently return an unrelated response if a client accidentally reuses a key. Including method, path, and a body hash makes misuse explicit.

**Cache all failures.** Caching a transient `500` prevents a legitimate retry from recovering. Caching all `4xx` is useful because those are deterministic request results; `5xx` and panics are retryable here.

**Unbounded storage or a cleanup goroutine.** An unbounded map leaks memory. A background goroutine adds lifecycle complexity. This version removes expired entries on ordinary requests and enforces a completed-entry limit.

**Distributed coordination.** This assessment is explicitly single-node. A multi-node version needs a shared durable store plus an atomic claim/lease for each key, durable response storage before releasing waiters, and recovery for expired claims after process crashes.
