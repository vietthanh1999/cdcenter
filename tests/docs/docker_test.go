package docs_test

import (
	"strings"
	"testing"
)

func TestDockerGoVersion(t *testing.T) {
	version := strings.TrimSpace(readFile(t, ".go-version"))
	if !strings.Contains(readFile(t, "Dockerfile"), " golang:"+version+"-alpine ") {
		t.Errorf("build the Docker image with Go %s from .go-version", version)
	}
}
