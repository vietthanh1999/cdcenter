package observability

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vietthanh1999/cdconnector/internal/checkpoint"
	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/relay"
	"github.com/vietthanh1999/cdconnector/internal/schemaregistry"
	"github.com/vietthanh1999/cdconnector/internal/source/postgres"
)

func registerStatus(t *testing.T, status *ProcessStatus, connector string, component Component) *ComponentStatus {
	t.Helper()
	check, err := status.RegisterStatus(connector, component)
	if err != nil {
		t.Fatal(err)
	}
	return check
}

func expectReply(t *testing.T, url string, code int, fragments ...string) string {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	body := string(data)
	if resp.StatusCode != code {
		t.Fatalf("GET %s: got %d %s, want %d", url, resp.StatusCode, body, code)
	}
	for _, fragment := range fragments {
		if !strings.Contains(body, fragment) {
			t.Fatalf("GET %s: %s does not contain %s", url, body, fragment)
		}
	}
	return body
}

func startStatusServer(t *testing.T, status *ProcessStatus) string {
	t.Helper()
	server := httptest.NewServer(BuildStatusHandler(status))
	t.Cleanup(server.Close)
	return server.URL
}

// The real stream reader retries against a closed port, so readiness follows the
// callbacks that a connector runtime will use.
func TestUnavailableSourceStatus(t *testing.T) {
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := closed.Addr().String()
	closed.Close()

	status := CreateStatus()
	source := registerStatus(t, status, "orders", ComponentSource)
	source.SetReadyStatus()
	url := startStatusServer(t, status)
	expectReply(t, url+"/readyz", http.StatusOK)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	retried := make(chan struct{}, 1)
	policy := relay.RetryPolicy{InitialDelay: 10 * time.Millisecond, MaxDelay: 20 * time.Millisecond, OnRetry: func(cause error, _ time.Duration) {
		if errors.Is(cause, postgres.ErrTransient) {
			source.SetFailureStatus(FailureSourceUnavailable)
		}
		select {
		case retried <- struct{}{}:
		default:
		}
	}}
	done := make(chan error, 1)
	go func() {
		done <- postgres.RunEventStream(ctx, config.Source{DSN: "postgres://cdc:top-secret@" + address + "/commerce?sslmode=disable"},
			config.Outbox{}, postgres.TransactionLimits{}, policy,
			func(*checkpoint.Manager) postgres.EventHandler {
				return func(context.Context, postgres.EventBatch) error { return nil }
			})
	}()
	select {
	case <-retried:
	case err := <-done:
		t.Fatalf("stream ended early: %v", err)
	}

	body := expectReply(t, url+"/readyz", http.StatusServiceUnavailable, `"component":"source"`, `"code":"source_unavailable"`)
	if strings.Contains(body, "top-secret") || strings.Contains(body, address) {
		t.Fatalf("response exposes the DSN: %s", body)
	}
	expectReply(t, url+"/livez", http.StatusOK)
	cancel()
	<-done
}

func TestReadinessStatus(t *testing.T) {
	status := CreateStatus()
	url := startStatusServer(t, status)
	expectReply(t, url+"/readyz", http.StatusServiceUnavailable, `"code":"starting"`)

	source := registerStatus(t, status, "orders", ComponentSource)
	expectReply(t, url+"/readyz", http.StatusServiceUnavailable, `"code":"starting"`)
	source.SetReadyStatus()
	expectReply(t, url+"/readyz", http.StatusOK)
	source.SetFailureStatus(FailureSourceUnavailable)
	expectReply(t, url+"/readyz", http.StatusServiceUnavailable)
	source.SetReadyStatus()
	expectReply(t, url+"/readyz/orders", http.StatusOK)
	expectReply(t, url+"/readyz/missing", http.StatusNotFound)

	status.SetStoppingStatus()
	source.SetReadyStatus() // A late report must not restore readiness.
	for _, path := range []string{"/readyz", "/readyz/orders"} {
		expectReply(t, url+path, http.StatusServiceUnavailable, `"code":"stopping"`)
	}
	expectReply(t, url+"/livez", http.StatusOK)
}

func TestRegistryStatus(t *testing.T) {
	var code atomic.Int32
	registry := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(int(code.Load()))
	}))
	defer registry.Close()
	client, err := schemaregistry.OpenRegistry(registry.URL)
	if err != nil {
		t.Fatal(err)
	}

	status := CreateStatus()
	registerStatus(t, status, "orders-json", ComponentSource).SetReadyStatus()
	registerStatus(t, status, "orders-avro", ComponentSource).SetReadyStatus()
	schema := registerStatus(t, status, "orders-avro", ComponentRegistry)
	url := startStatusServer(t, status)

	for _, tc := range []struct {
		response int32
		cause    error
		failure  FailureCode
	}{
		{http.StatusServiceUnavailable, schemaregistry.ErrTransient, FailureSchemaUnavailable},
		{http.StatusNotFound, schemaregistry.ErrMissing, FailureSchemaBlocked},
	} {
		code.Store(tc.response)
		if _, err := client.ResolveWriter(t.Context(), schemaregistry.Revision{Subject: "orders", Version: 1}); !errors.Is(err, tc.cause) {
			t.Fatalf("got %v, want %v", err, tc.cause)
		}
		schema.SetFailureStatus(tc.failure)
		expectReply(t, url+"/readyz/orders-avro", http.StatusServiceUnavailable, `"component":"registry"`, string(tc.failure))
		expectReply(t, url+"/readyz", http.StatusServiceUnavailable, `{"name":"orders-json","ready":true}`)
		expectReply(t, url+"/readyz/orders-json", http.StatusOK)
		expectReply(t, url+"/livez", http.StatusOK)
	}
}

func TestRegisterStatus(t *testing.T) {
	status := CreateStatus()
	registerStatus(t, status, "orders", ComponentSource)
	if _, err := status.RegisterStatus("orders", ComponentSource); err == nil {
		t.Fatal("accepted a duplicate component")
	}
	if _, err := status.RegisterStatus(" ", ComponentSource); err == nil {
		t.Fatal("accepted an empty connector name")
	}
}

func TestRunStatusServer(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- RunStatusServer(ctx, listener, CreateStatus()) }()
	expectReply(t, "http://"+listener.Addr().String()+"/livez", http.StatusOK)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if err := RunStatusServer(t.Context(), listener, CreateStatus()); err == nil {
		t.Fatal("expected an error from a closed listener")
	}
}
