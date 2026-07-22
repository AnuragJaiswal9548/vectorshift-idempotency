package main

import (
	"fmt"
	"log"
	"net/http"
	"sync/atomic"
	"time"

	"vectorshift-idempotency/idempotency"
)

func main() {
	var executions atomic.Int32
	createOrder := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count := executions.Add(1)
		time.Sleep(500 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, `{"order_id":"%d"}`+"\n", count)
	})

	mux := http.NewServeMux()
	mux.Handle("POST /orders", idempotency.Middleware(1_000, 3_600)(createOrder))
	log.Println("listening on http://localhost:8080")
	log.Println("try two POSTs with the same Idempotency-Key")
	log.Fatal(http.ListenAndServe(":8080", mux))
}
