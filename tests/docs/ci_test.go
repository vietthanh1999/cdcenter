package docs_test

import (
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func TestDocumentedCI(t *testing.T) {
	guide := readFile(t, "docs/development.md")
	makefile := readFile(t, "Makefile")
	var workflow struct {
		Jobs map[string]struct {
			Steps []struct {
				Name string
				Run  string
				With map[string]string
			}
		}
	}
	if err := yaml.Unmarshal([]byte(readFile(t, ".github/workflows/ci.yml")), &workflow); err != nil {
		t.Fatal(err)
	}

	for target, job := range map[string]string{"postgres-check": "postgres", "capture-check": "postgres", "kafka-check": "kafka", "e2e-check": "kafka"} {
		command := "make " + target
		found := false
		for _, step := range workflow.Jobs[job].Steps {
			if step.Run == command {
				found = true
				break
			}
		}
		if !found || !strings.Contains(guide, "| `"+command+"` |") || !strings.Contains(makefile, "\n"+target+":") {
			t.Errorf("keep %s in sync across the %s job, Makefile and development guide", command, job)
		}
	}

	var targets []string
	for _, step := range workflow.Jobs["go"].Steps {
		if file, ok := step.With["go-version-file"]; ok {
			version := strings.TrimSpace(readFile(t, file))
			if !strings.Contains(guide, "Go `"+version+"`") {
				t.Errorf("document Go %s in docs/development.md", version)
			}
		}
		if step.Run == "" {
			continue
		}
		row := "| " + step.Name + " | `" + step.Run + "` |"
		if !strings.Contains(guide, row) {
			t.Errorf("missing CI step in docs/development.md: %s", row)
		}
		targets = append(targets, strings.TrimPrefix(step.Run, "make "))
	}
	if len(targets) == 0 || !strings.Contains(makefile, "\ncheck: "+strings.Join(targets, " ")+"\n") {
		t.Error("make check must reproduce the CI steps in order")
	}
	_, rest, ok := strings.Cut(makefile, "STATICCHECK_VERSION := ")
	version, _, _ := strings.Cut(rest, "\n")
	if !ok || !strings.Contains(guide, "Staticcheck `"+version+"`") {
		t.Error("document the pinned Staticcheck version in docs/development.md")
	}
}
