// Package idempotency provides retry-safe HTTP middleware for POST endpoints.
package idempotency

import (
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
)

const Header = "Idempotency-Key"

func Middleware(maxEntries int, ttlSeconds int64) func(http.Handler) http.Handler {
	store := newStore(maxEntries, ttlSeconds)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := r.Header.Get(Header)
			if key == "" {
				next.ServeHTTP(w, r)
				return
			}

			fingerprint, err := fingerprint(r)
			if err != nil {
				http.Error(w, "could not read request body", http.StatusBadRequest)
				return
			}

			entry, action := store.begin(key, fingerprint)
			switch action {
			case conflict:
				http.Error(w, "idempotency key was used for a different request", http.StatusConflict)
				return
			case atCapacity:
				http.Error(w, "idempotency store is temporarily full", http.StatusServiceUnavailable)
				return
			case replay:
				writeResponse(w, entry.response)
				return
			case wait:
				<-entry.done
				writeResponse(w, entry.response)
				return
			case execute:
				capture := newCapture(w)
				cache := true
				defer func() {
					if recover() != nil {
						cache = false
						if !capture.wroteHeader {
							http.Error(capture, "internal server error", http.StatusInternalServerError)
						}
					}
					response := capture.response()
					// 5xx responses are returned to current waiters but not stored,
					// allowing a later retry to execute the handler again.
					store.finish(key, entry, response, cache && response.status < 500)
				}()
				next.ServeHTTP(capture, r)
			}
		})
	}
}

func fingerprint(r *http.Request) (string, error) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		return "", err
	}
	r.Body.Close()
	r.Body = io.NopCloser(newReader(body))
	sum := sha256.Sum256(body)
	return fmt.Sprintf("%s %s %x", r.Method, r.URL.Path, sum), nil
}
