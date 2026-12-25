package observability

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"time"
)

// BuildStatusHandler exposes liveness at /livez and readiness at /readyz and
// /readyz/{connector}. Probes read memory only and never contact a dependency.
func BuildStatusHandler(status *ProcessStatus) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) {
		writeStatus(w, http.StatusOK, map[string]bool{"live": true})
	})
	writeReport := func(w http.ResponseWriter, r *http.Request) {
		report, found := status.buildReport(r.PathValue("connector"))
		code := http.StatusOK
		switch {
		case !found:
			http.Error(w, "unknown connector", http.StatusNotFound)
			return
		case !report.Ready:
			code = http.StatusServiceUnavailable
		}
		writeStatus(w, code, report)
	}
	mux.HandleFunc("GET /readyz", writeReport)
	mux.HandleFunc("GET /readyz/{connector}", writeReport)
	return mux
}

func writeStatus(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(body) // The probe client may already be gone.
}

// RunStatusServer serves probes on listener until ctx ends, then closes it. Keep
// ctx separate from the streaming context and cancel it after draining, so
// probes can observe the stopping state.
func RunStatusServer(ctx context.Context, listener net.Listener, status *ProcessStatus) error {
	server := &http.Server{
		Handler:           BuildStatusHandler(status),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	err := server.Shutdown(shutdown)
	if err != nil {
		_ = server.Close()
	}
	if serveErr := <-served; !errors.Is(serveErr, http.ErrServerClosed) {
		return errors.Join(err, serveErr)
	}
	return err
}
