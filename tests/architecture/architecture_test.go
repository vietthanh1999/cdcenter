package architecture_test

import (
	"bytes"
	"encoding/json"
	"os/exec"
	"slices"
	"strings"
	"testing"
)

func matchesPackageName(path, root string) bool {
	return path == root || strings.HasPrefix(path, root+"/")
}

// Owners apply to direct production imports. Tests may use independent readers
// and drivers to verify the wire format and exercise real infrastructure.
var driverOwners = map[string][]string{
	"github.com/spf13/cobra":     {"internal/cli"},
	"github.com/jackc/pgx":       {"internal/source/postgres"},
	"github.com/jackc/pglogrepl": {"internal/source/postgres"},
	"github.com/twmb/franz-go":   {"internal/sink/kafka"},
	"github.com/hamba/avro":      {"internal/encoding", "internal/schemaregistry"},
}

var corePackages = []string{"internal/checkpoint", "internal/config", "internal/routing", "internal/outbox", "internal/relay"}
var blockedDependencies = []string{
	"net/http", "internal/source", "internal/sink", "internal/schemaregistry",
	"github.com/hamba/avro", "github.com/spf13/cobra",
}

func matchesPackageList(path string, roots []string) bool {
	return slices.ContainsFunc(roots, func(root string) bool { return matchesPackageName(path, root) })
}

func isAllowedArchitectureDependency(owner, dependency string, direct bool) bool {
	if matchesPackageList(owner, corePackages) && matchesPackageList(dependency, blockedDependencies) {
		return false
	}
	if !direct {
		return true
	}
	for driver, allowed := range driverOwners {
		if matchesPackageName(dependency, driver) {
			return matchesPackageList(owner, allowed)
		}
	}
	return true
}

func TestArchitectureRules(t *testing.T) {
	for _, tc := range []struct {
		owner, dep      string
		direct, allowed bool
	}{
		{"internal/checkpoint", "internal/source/postgres", false, false},
		{"internal/config", "net/http", false, false},
		{"internal/config", "net/url", true, true},
		{"internal/relay", "internal/sink/kafka", false, false},
		{"internal/cli", "github.com/spf13/cobra", true, true},
		{"internal/sink/kafkaextra", "github.com/twmb/franz-go/pkg/kgo", true, false},
		{"internal/sink/kafka", "github.com/twmb/franz-go/pkg/kgo", true, true},
		{"internal/sink/kafka", "github.com/hamba/avro/v2", false, true},
	} {
		if isAllowedArchitectureDependency(tc.owner, tc.dep, tc.direct) != tc.allowed {
			t.Errorf("unexpected policy for %+v", tc)
		}
	}
}

func TestArchitectureDependencies(t *testing.T) {
	cmd := exec.Command("go", "list", "-json=ImportPath,Imports,Deps,Module", "./cmd/...", "./internal/...")
	cmd.Dir = "../.."
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	data, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list: %v %s", err, stderr.String())
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	if !decoder.More() {
		t.Fatal("no production packages found")
	}
	for decoder.More() {
		var pkg struct {
			ImportPath    string
			Imports, Deps []string
			Module        struct{ Path string }
		}
		if err := decoder.Decode(&pkg); err != nil {
			t.Fatal(err)
		}
		prefix := pkg.Module.Path + "/"
		owner := strings.TrimPrefix(pkg.ImportPath, prefix)
		direct := make(map[string]bool)
		for _, path := range pkg.Imports {
			direct[path] = true
		}
		for _, path := range pkg.Deps {
			dep := strings.TrimPrefix(path, prefix)
			if !isAllowedArchitectureDependency(owner, dep, direct[path]) {
				t.Errorf("%s must not depend on %s (direct=%t)", owner, dep, direct[path])
			}
		}
	}
}
