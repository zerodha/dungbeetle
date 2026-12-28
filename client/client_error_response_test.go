package client

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// A gateway or proxy in front of DungBeetle answers with a plain-text body, not
// the API's JSON envelope. The client should report the status it got, not a
// JSON parse failure.
func TestNonJSONErrorResponseReportsTheStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("<html><body>502 Bad Gateway</body></html>"))
	}))
	defer srv.Close()

	c := New(&Opt{RootURL: srv.URL, HTTPClient: srv.Client()})
	err := c.DeleteJob("job_1", false)
	if err == nil {
		t.Fatal("expected an error for a 502 response")
	}
	if !strings.Contains(err.Error(), "502") {
		t.Fatalf("error does not name the status: %v", err)
	}
	if strings.Contains(err.Error(), "unmarshaling") {
		t.Fatalf("error is a JSON parse failure instead of the HTTP status: %v", err)
	}
}

// The API's own error envelope still wins when the body is JSON.
func TestJSONErrorResponseReportsTheMessage(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"status":"error","message":"invalid characters in the job_id"}`))
	}))
	defer srv.Close()

	c := New(&Opt{RootURL: srv.URL, HTTPClient: srv.Client()})
	err := c.DeleteJob("job_1", false)
	if err == nil {
		t.Fatal("expected an error for a 400 response")
	}
	if !strings.Contains(err.Error(), "invalid characters in the job_id") {
		t.Fatalf("error lost the API message: %v", err)
	}
}

// A proxy can also answer with a status and no body at all.
func TestEmptyErrorResponseReportsTheStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	c := New(&Opt{RootURL: srv.URL, HTTPClient: srv.Client()})
	err := c.DeleteJob("job_1", false)
	if err == nil {
		t.Fatal("expected an error for a 500 response")
	}
	if !strings.Contains(err.Error(), "500") || !strings.Contains(err.Error(), "Internal Server Error") {
		t.Fatalf("error does not name the status: %v", err)
	}
}
