package schemaregistry

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRegistryCache(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || !strings.HasSuffix(r.URL.Path, "/versions/1") {
			t.Errorf("unexpected lookup %s %s", r.Method, r.URL.Path)
		}
		id := requests.Add(1)
		subject := strings.Split(r.URL.Path, "/")[2]
		fmt.Fprintf(w, `{"id":%d,"subject":%q,"version":1,"schema":"{\"type\":\"record\",\"name\":\"Event\",\"fields\":[]}" }`, id, subject)
	}))
	defer server.Close()
	client, err := OpenRegistry(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	first := Revision{"orders", 1}
	var group sync.WaitGroup
	for range 20 {
		group.Add(1)
		go func() {
			defer group.Done()
			w, err := client.ResolveWriter(t.Context(), first)
			if err != nil || w.ID != 1 {
				t.Errorf("writer %v error %v", w, err)
			}
		}()
	}
	group.Wait()
	if requests.Load() != 1 {
		t.Fatal("concurrent miss was not shared")
	}
	for i := range cacheLimit {
		if _, err := client.ResolveWriter(t.Context(), Revision{fmt.Sprint(i), 1}); err != nil {
			t.Fatal(err)
		}
	}
	if w, err := client.ResolveWriter(t.Context(), first); err != nil || w.ID != cacheLimit+2 {
		t.Fatal("expected eviction", w, err)
	}
}

func TestRegistryFailureRecovery(t *testing.T) {
	var status atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if status.Load() != 200 {
			http.Error(w, "private", int(status.Load()))
			return
		}
		fmt.Fprint(w, `{"id":4,"subject":"orders","version":2,"schema":"{\"type\":\"record\",\"name\":\"Event\",\"fields\":[]}"}`)
	}))
	defer server.Close()
	client, err := OpenRegistry(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	ref := Revision{"orders", 2}
	for code, want := range map[int32]error{403: ErrDenied, 404: ErrMissing, 429: ErrTransient, 503: ErrTransient, 400: ErrInvalid} {
		status.Store(code)
		if _, err := client.ResolveWriter(t.Context(), ref); !errors.Is(err, want) {
			t.Fatalf("status %d: %v", code, err)
		}
	}
	status.Store(200)
	if w, err := client.ResolveWriter(t.Context(), ref); err != nil || w.ID != 4 {
		t.Fatal(w, err)
	}
	other, err := OpenRegistry("http://user:private@127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.ResolveWriter(t.Context(), ref); !errors.Is(err, ErrTransient) || strings.Contains(err.Error(), "private") {
		t.Fatal("endpoint isolation or redaction failure")
	}
}

func TestRegistryCancellation(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-release }))
	defer server.Close()
	defer close(release)
	client, err := OpenRegistry(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := client.ResolveWriter(ctx, Revision{"order", 1}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}
