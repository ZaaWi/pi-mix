package main

import (
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

var ingestorClient = &http.Client{
	Timeout: 6 * time.Second,
	CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

func ingestorRequest(r *http.Request, path string, body io.Reader) (*http.Response, error) {
	base := os.Getenv("INGESTOR_URL")
	if base == "" {
		base = "http://ingestor-internal.database.svc.cluster.local:8090"
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, strings.TrimRight(base, "/")+path, body)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return ingestorClient.Do(req)
}

func relayIngestor(w http.ResponseWriter, r *http.Request, path string, body io.Reader) {
	resp, err := ingestorRequest(r, path, body)
	if err != nil {
		log.Printf("ingestor %s: %v", path, err)
		http.Error(w, "ingestor unavailable", http.StatusServiceUnavailable)
		return
	}
	defer resp.Body.Close()
	w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(resp.StatusCode)
	io.Copy(w, resp.Body)
}

func relayCycleChange(w http.ResponseWriter, r *http.Request, path string) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8192))
	if err != nil {
		http.Error(w, "invalid cycle change", http.StatusBadRequest)
		return
	}
	relayIngestor(w, r, path, strings.NewReader(string(body)))
}

func handleCudyCycleEdit(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPut {
		w.Header().Set("Allow", http.MethodPut)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	id := r.PathValue("id")
	if id == "" || strings.Contains(id, "/") || id == "." || id == ".." {
		http.Error(w, "invalid cycle ID", http.StatusBadRequest)
		return
	}
	relayCycleChange(w, r, "/internal/cudy/cycles/"+url.PathEscape(id))
}
