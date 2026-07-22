package idempotency

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func request(handler http.Handler, key, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	if key != "" {
		req.Header.Set(Header, key)
	}
	result := httptest.NewRecorder()
	handler.ServeHTTP(result, req)
	return result
}

func TestNoKeyRunsHandlerEachTime(t *testing.T) {
	var calls atomic.Int32
	handler := Middleware(10, 60)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusCreated)
	}))
	request(handler, "", "/orders", "one")
	request(handler, "", "/orders", "one")
	if got := calls.Load(); got != 2 {
		t.Fatalf("calls = %d, want 2", got)
	}
}

func TestReplayPreservesResponseAndBodyForHandler(t *testing.T) {
	var calls atomic.Int32
	handler := Middleware(10, 60)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("X-Request-Body", string(body))
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("created"))
	}))
	first := request(handler, "order-1", "/orders", "coffee")
	second := request(handler, "order-1", "/orders", "coffee")
	if calls.Load() != 1 {
		t.Fatal("handler ran more than once")
	}
	if first.Code != http.StatusCreated || second.Code != http.StatusCreated || second.Body.String() != "created" {
		t.Fatalf("unexpected replay: first=%d second=%d body=%q", first.Code, second.Code, second.Body.String())
	}
	if second.Header().Get("X-Request-Body") != "coffee" {
		t.Fatal("response headers were not replayed")
	}
}

func TestConcurrentRetryWaitsAndReplays(t *testing.T) {
	var calls atomic.Int32
	started := make(chan struct{})
	release := make(chan struct{})
	handler := Middleware(10, 60)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		close(started)
		<-release
		_, _ = w.Write([]byte("ok"))
	}))
	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() { firstDone <- request(handler, "order-1", "/orders", "coffee") }()
	<-started
	secondDone := make(chan *httptest.ResponseRecorder, 1)
	go func() { secondDone <- request(handler, "order-1", "/orders", "coffee") }()
	close(release)
	first, second := <-firstDone, <-secondDone
	if calls.Load() != 1 || first.Body.String() != "ok" || second.Body.String() != "ok" {
		t.Fatalf("calls=%d first=%q second=%q", calls.Load(), first.Body.String(), second.Body.String())
	}
}

func TestSameKeyDifferentRequestConflicts(t *testing.T) {
	var calls atomic.Int32
	handler := Middleware(10, 60)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte("ok"))
	}))
	request(handler, "order-1", "/orders", "coffee")
	if got := request(handler, "order-1", "/orders", "tea"); got.Code != http.StatusConflict {
		t.Fatalf("body conflict status = %d, want 409", got.Code)
	}
	if got := request(handler, "order-1", "/other", "coffee"); got.Code != http.StatusConflict {
		t.Fatalf("route conflict status = %d, want 409", got.Code)
	}
	if calls.Load() != 1 {
		t.Fatal("conflicting requests must not execute")
	}
}

func TestClientErrorsReplayButServerErrorsRetry(t *testing.T) {
	var clientCalls atomic.Int32
	clientHandler := Middleware(10, 60)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clientCalls.Add(1)
		http.Error(w, "invalid", http.StatusBadRequest)
	}))
	request(clientHandler, "bad-1", "/orders", "bad")
	if got := request(clientHandler, "bad-1", "/orders", "bad"); got.Code != http.StatusBadRequest || clientCalls.Load() != 1 {
		t.Fatalf("4xx should replay: code=%d calls=%d", got.Code, clientCalls.Load())
	}

	var serverCalls atomic.Int32
	serverHandler := Middleware(10, 60)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if serverCalls.Add(1) == 1 {
			http.Error(w, "temporary", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusCreated)
	}))
	if got := request(serverHandler, "server-1", "/orders", "x"); got.Code != http.StatusInternalServerError {
		t.Fatal("first call should fail")
	}
	if got := request(serverHandler, "server-1", "/orders", "x"); got.Code != http.StatusCreated || serverCalls.Load() != 2 {
		t.Fatalf("5xx should re-execute: code=%d calls=%d", got.Code, serverCalls.Load())
	}
}

func TestInFlightFailureUnblocksWaiterAndAllowsLaterRetry(t *testing.T) {
	store := newStore(10, 60)
	owner, ownerAction := store.begin("failure-1", "fingerprint")
	if ownerAction != execute {
		t.Fatalf("owner action = %v, want execute", ownerAction)
	}

	type result struct {
		entry  *entry
		action action
	}
	waiterResult := make(chan result, 1)
	go func() {
		entry, action := store.begin("failure-1", "fingerprint")
		waiterResult <- result{entry: entry, action: action}
	}()
	waiter := <-waiterResult
	if waiter.action != wait {
		t.Fatalf("waiter action = %v, want wait", waiter.action)
	}

	store.finish("failure-1", owner, recordedResponse{status: http.StatusServiceUnavailable}, false)
	<-waiter.entry.done
	if waiter.entry.response.status != http.StatusServiceUnavailable {
		t.Fatalf("waiter status = %d, want 503", waiter.entry.response.status)
	}
	if _, action := store.begin("failure-1", "fingerprint"); action != execute {
		t.Fatalf("later retry action = %v, want execute", action)
	}
}

func TestPanicAllowsLaterRetry(t *testing.T) {
	var calls atomic.Int32
	handler := Middleware(10, 60)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			panic("boom")
		}
		w.WriteHeader(http.StatusCreated)
	}))
	if got := request(handler, "panic-1", "/orders", "x"); got.Code != http.StatusInternalServerError {
		t.Fatalf("panic status = %d, want 500", got.Code)
	}
	if got := request(handler, "panic-1", "/orders", "x"); got.Code != http.StatusCreated || calls.Load() != 2 {
		t.Fatalf("panic retry: code=%d calls=%d", got.Code, calls.Load())
	}
}

func TestTTLExpiryAndCapacityPermitNewExecution(t *testing.T) {
	var calls atomic.Int32
	handler := Middleware(1, 1)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusCreated)
	}))
	request(handler, "one", "/orders", "x")
	request(handler, "two", "/orders", "x") // capacity evicts "one"
	request(handler, "one", "/orders", "x")
	if calls.Load() != 3 {
		t.Fatalf("capacity should evict completed item; calls=%d", calls.Load())
	}

	time.Sleep(1100 * time.Millisecond)
	request(handler, "one", "/orders", "x")
	if calls.Load() != 4 {
		t.Fatalf("TTL should expire completed item; calls=%d", calls.Load())
	}
}

func TestNewKeyIsRejectedWhenAllCapacityIsInFlight(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	handler := Middleware(1, 60)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
	}))
	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() { firstDone <- request(handler, "one", "/orders", "x") }()
	<-started
	if got := request(handler, "two", "/orders", "x"); got.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", got.Code)
	}
	close(release)
	<-firstDone
}
