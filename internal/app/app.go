// Package app coordinates CDConnector startup independently of the command line.
package app

import (
	"fmt"
	"log/slog"

	"github.com/vietthanh1999/cdconnector/internal/config"
)

// CheckConfig returns the number of connectors only after the entire file passes
// validation. Never log the config itself, which contains connection credentials.
func CheckConfig(path string, logger *slog.Logger) (int, error) {
	cfg, err := config.LoadConfig(path)
	if err != nil {
		return 0, err
	}
	if err := cfg.ValidateConfig(); err != nil {
		return 0, fmt.Errorf("invalid configuration: %w", err)
	}

	log := logger.With("component", "config")
	for _, connector := range cfg.Connectors {
		log.Info("Connector configuration validated", "connector", connector.Name)
	}
	return len(cfg.Connectors), nil
}
