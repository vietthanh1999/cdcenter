package app_test

import (
	"bytes"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/vietthanh1999/cdconnector/internal/app"
)

func TestCheckConfigFailure(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	path := filepath.Join(t.TempDir(), "config.yaml")
	count, err := app.CheckConfig(path, logger)
	if !errors.Is(err, os.ErrNotExist) || count != 0 {
		t.Fatalf("missing file: got count %d, error %v", count, err)
	}

	t.Setenv("POSTGRES_DSN", "")
	count, err = app.CheckConfig("../../configs/example.yaml", logger)
	if err == nil || count != 0 || logs.Len() != 0 {
		t.Fatal("failed startup must not report validated connectors")
	}
}

func TestCheckConfigSuccess(t *testing.T) {
	t.Setenv("POSTGRES_DSN", "postgres://localhost/commerce")
	count, err := app.CheckConfig("../../configs/example.yaml", slog.New(slog.DiscardHandler))
	if err != nil || count != 1 {
		t.Fatalf("got count %d, error %v", count, err)
	}
}
