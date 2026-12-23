// Package docs_test verifies the public guides against the repository checkout.
package docs_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/vietthanh1999/cdconnector/internal/cli"
	"github.com/vietthanh1999/cdconnector/internal/config"
	"github.com/vietthanh1999/cdconnector/internal/encoding"
	"github.com/vietthanh1999/cdconnector/internal/outbox"
	"github.com/vietthanh1999/cdconnector/internal/routing"
)

const root = "../.."

func readFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(root, path))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func readBlock(t *testing.T, file, language string) string {
	t.Helper()
	_, body, ok := strings.Cut(readFile(t, file), "```"+language+"\n")
	code, _, found := strings.Cut(body, "\n```")
	if !ok || !found {
		t.Fatalf("missing %s block in %s", language, file)
	}
	return code
}

func TestCLIExample(t *testing.T) {
	t.Setenv("POSTGRES_DSN", "postgres://localhost/commerce")
	const guide = "docs/development.md"
	_, command, ok := strings.Cut(readBlock(t, guide, "sh"), "./bin/cdc ")
	if !ok {
		t.Fatal("expected a ./bin/cdc invocation in the development guide")
	}
	args := strings.Fields(command)
	if len(args) != 3 || args[0] != "run" || args[1] != "--config" || args[2] != "configs/example.yaml" {
		t.Fatalf("update the CLI example check for %q", command)
	}
	args[2] = filepath.Join(root, args[2])
	var out bytes.Buffer
	cmd := cli.BuildRootCommand(slog.New(slog.DiscardHandler))
	cmd.SetArgs(args)
	cmd.SetOut(&out)
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	if want := readBlock(t, guide, "text") + "\n"; out.String() != want {
		t.Fatalf("CLI output %q differs from documented %q", out.String(), want)
	}
}

func TestConfigReference(t *testing.T) {
	fields := map[string]bool{}
	var collectFields func(reflect.Type, string)
	collectFields = func(typ reflect.Type, prefix string) {
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			name := prefix + strings.Split(f.Tag.Get("yaml"), ",")[0]
			switch f.Type.Kind() {
			case reflect.Struct:
				collectFields(f.Type, name+".")
			default:
				fields[name] = true
				if f.Type == reflect.TypeOf([]config.Connector{}) {
					collectFields(f.Type.Elem(), "")
				} else if f.Type.Kind() == reflect.Slice && f.Type.Elem().Kind() == reflect.Struct {
					collectFields(f.Type.Elem(), name+".")
				}
			}
		}
	}
	collectFields(reflect.TypeOf(config.Config{}), "")
	rows := regexp.MustCompile("(?m)^\\| `([a-z0-9_.]+)` \\|")
	for _, m := range rows.FindAllStringSubmatch(readFile(t, "docs/configuration.md"), -1) {
		if !fields[m[1]] {
			t.Errorf("unknown or duplicate field %s", m[1])
		}
		delete(fields, m[1])
	}
	for name := range fields {
		t.Errorf("document %s in docs/configuration.md", name)
	}
}

func TestArchitecture(t *testing.T) {
	const file = "docs/architecture.md"
	example := readBlock(t, file, "json")
	var event outbox.Event
	decoder := json.NewDecoder(strings.NewReader(example))
	decoder.DisallowUnknownFields()
	if !json.Valid([]byte(example)) {
		t.Fatal("invalid Kafka JSON example")
	}
	if err := decoder.Decode(&event); err != nil {
		t.Fatalf("Kafka example differs from the event model: %v", err)
	}
	if err := event.ValidateEvent(); err != nil {
		t.Fatalf("invalid Kafka event: %v", err)
	}
	encodeValue, err := encoding.ResolveEncoder(config.Serialization{})
	if err != nil {
		t.Fatal(err)
	}
	value, err := encodeValue(t.Context(), "commerce.order.events.v1", event)
	if err != nil {
		t.Fatal(err)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, []byte(example)); err != nil || !bytes.Equal(compact.Bytes(), value) {
		t.Errorf("architecture example must match encoded JSON: %s", value)
	}
	key, err := routing.ResolveKey(event.AggregateID)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(readFile(t, "README.md"), "| Key | `"+string(key)+"` |") {
		t.Errorf("README key must match the architecture event key %q", key)
	}
	guide := readFile(t, file)
	cmd := exec.Command("go", "list", "-f", "{{.Dir}}", "./cmd/...", "./internal/...")
	cmd.Dir = root
	// On a cold module cache, go list writes download progress to stderr.
	var diagnostics bytes.Buffer
	cmd.Stderr = &diagnostics
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list: %v: %s", err, diagnostics.String())
	}
	base, err := filepath.Abs(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		pkg, err := filepath.Rel(base, dir)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(guide, "](../"+filepath.ToSlash(pkg)+")") {
			t.Errorf("document package %s in %s", pkg, file)
		}
	}
}

func TestLocalLinks(t *testing.T) {
	files := []string{"README.md", "CONTRIBUTING.md", "ROADMAP.md", "AGENTS.md", ".agents/README.md", ".agents/skills/go-function-naming/SKILL.md"}
	err := filepath.WalkDir(filepath.Join(root, "docs"), func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && filepath.Ext(path) == ".md" {
			name, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			files = append(files, name)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	link := regexp.MustCompile(`\]\(([^)]+)\)`)
	heading := regexp.MustCompile(`(?m)^#+ (.+)$`)
	punctuation := regexp.MustCompile(`[^a-z0-9 _-]`)
	for _, file := range files {
		for _, m := range link.FindAllStringSubmatch(readFile(t, file), -1) {
			if strings.Contains(m[1], "://") {
				continue
			}
			path, anchor, _ := strings.Cut(m[1], "#")
			target := file
			if path != "" {
				target = filepath.Join(filepath.Dir(file), path)
			}
			if _, err := os.Stat(filepath.Join(root, target)); err != nil {
				t.Errorf("%s: broken link %s", file, m[1])
				continue
			}
			if anchor == "" {
				continue
			}
			found := false
			for _, h := range heading.FindAllStringSubmatch(readFile(t, target), -1) {
				slug := punctuation.ReplaceAllString(strings.ToLower(h[1]), "")
				if strings.ReplaceAll(slug, " ", "-") == anchor {
					found = true
					break
				}
			}
			if !found {
				t.Errorf("%s: missing heading %s", file, m[1])
			}
		}
	}
}

func TestReadmeExamples(t *testing.T) {
	for _, lang := range []string{"sh", "text"} {
		if readBlock(t, "README.md", lang) != readBlock(t, "docs/development.md", lang) {
			t.Errorf("README %s example differs from the tested CLI guide", lang)
		}
	}

	t.Setenv("POSTGRES_DSN", "postgres://localhost/commerce")
	cfg, err := config.LoadConfig(filepath.Join(root, "configs/example.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	template, err := routing.ParseTopicTemplate(cfg.Connectors[0].Sink.TopicTemplate)
	if err != nil {
		t.Fatal(err)
	}
	topic, err := template.ResolveTopic("order")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"README.md", "docs/configuration.md", "docs/architecture.md", "docs/images/outbox-relay.svg"} {
		if !strings.Contains(readFile(t, path), topic) {
			t.Errorf("%s must show the example topic %q", path, topic)
		}
	}
}

func TestRelayDiagramName(t *testing.T) {
	_, section, ok := strings.Cut(readFile(t, "README.md"), "## How it works\n")
	section, _, _ = strings.Cut(section, "\n## ")
	if !ok || !strings.Contains(section, "CDConnector") || !strings.Contains(section, "(docs/images/outbox-relay.svg)") {
		t.Fatal("show CDConnector and its relay diagram in How it works")
	}
	diagram := readFile(t, "docs/images/outbox-relay.svg")
	if !strings.Contains(diagram, ">CDConnector</text>") {
		t.Fatal("label the relay CDConnector in the diagram")
	}
}

func TestAvroConfigExample(t *testing.T) {
	t.Setenv("POSTGRES_DSN", "postgres://localhost/commerce")
	t.Setenv("SCHEMA_REGISTRY_URL", "http://127.0.0.1:1/apis/ccompat/v7")
	example := readFile(t, "configs/example.yaml")
	block := strings.TrimSpace(readBlock(t, "docs/configuration.md", "yaml"))
	example = strings.Replace(example, "serialization:\n      format: json", strings.ReplaceAll(block, "\n", "\n    "), 1)
	example = strings.Replace(example, "commerce.{{aggregate_type}}.events.v1", "commerce.{{aggregate_type}}.events.v2", 1)
	path := filepath.Join(t.TempDir(), "avro.yaml")
	if err := os.WriteFile(path, []byte(example), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := cfg.ValidateConfig(); err != nil {
		t.Fatal(err)
	}
	if cfg.Connectors[0].Serialization.Format != "avro" {
		t.Fatal("expected documented Avro settings")
	}
}
