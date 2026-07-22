package idempotency

import (
	"bytes"
	"net/http"
)

type recordedResponse struct {
	status  int
	header  http.Header
	body    []byte
}

type captureWriter struct {
	w           http.ResponseWriter
	status      int
	wroteHeader bool
	body        bytes.Buffer
}

func newCapture(w http.ResponseWriter) *captureWriter {
	return &captureWriter{w: w, status: http.StatusOK}
}

func (c *captureWriter) Header() http.Header { return c.w.Header() }

func (c *captureWriter) WriteHeader(status int) {
	if c.wroteHeader {
		return
	}
	c.wroteHeader = true
	c.status = status
	c.w.WriteHeader(status)
}

func (c *captureWriter) Write(body []byte) (int, error) {
	if !c.wroteHeader {
		c.WriteHeader(http.StatusOK)
	}
	c.body.Write(body)
	return c.w.Write(body)
}

func (c *captureWriter) response() recordedResponse {
	return recordedResponse{
		status: c.status,
		header: c.w.Header().Clone(),
		body:   append([]byte(nil), c.body.Bytes()...),
	}
}

func writeResponse(w http.ResponseWriter, response recordedResponse) {
	for key, values := range response.header {
		w.Header()[key] = append([]string(nil), values...)
	}
	w.WriteHeader(response.status)
	_, _ = w.Write(response.body)
}

func newReader(body []byte) *bytes.Reader { return bytes.NewReader(body) }
