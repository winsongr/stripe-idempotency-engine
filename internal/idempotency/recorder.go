package idempotency

import (
	"bytes"
	"net/http"
)

// recorder wraps http.ResponseWriter to capture status, headers, and body so
// the middleware can store the response for future replay without the client
// seeing any difference.
type recorder struct {
	http.ResponseWriter
	status int
	buf    bytes.Buffer
}

func newRecorder(w http.ResponseWriter) *recorder {
	return &recorder{ResponseWriter: w, status: http.StatusOK}
}

func (r *recorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

func (r *recorder) Write(b []byte) (int, error) {
	r.buf.Write(b)
	return r.ResponseWriter.Write(b)
}

func (r *recorder) capturedHeaders() map[string][]string {
	h := make(map[string][]string, len(r.ResponseWriter.Header()))
	for k, vs := range r.ResponseWriter.Header() {
		cp := make([]string, len(vs))
		copy(cp, vs)
		h[k] = cp
	}
	return h
}
