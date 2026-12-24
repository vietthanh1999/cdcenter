package specs_test

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var specPath = regexp.MustCompile(`^docs/specs/([0-9]{4}-)?[a-z][a-z0-9]*(-[a-z0-9]+)*\.md$`)
var vietnamese = regexp.MustCompile(`(?i)[àáăâãđèéêìíòóôõơùúưýạ-ỹ]`)

var specSections = []struct {
	heading      string
	requiredLine *regexp.Regexp
	hint         string
}{
	{"1. Bối cảnh và vấn đề", nil, ""},
	{"2. Mục tiêu và giải pháp", nil, ""},
	{"3. User Stories", regexp.MustCompile(`(?m)^1\. +\S`), "start the numbered list with '1. '"},
	{"4. Hành vi mong đợi", nil, ""},
	{"5. Quyết định thiết kế và kiến trúc", nil, ""},
	{"6. Phạm vi loại trừ", nil, ""},
	{"7. Tiêu chí nghiệm thu", regexp.MustCompile(`(?m)^- \[[ xX]\] +\S`), "include a checkbox such as '- [ ] ...'"},
	{"8. Chiến lược kiểm thử", nil, ""},
	{"9. Rủi ro và khả năng tương thích", nil, ""},
}

func readTemplateFields(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile("../../docs/spec-template.md")
	if err != nil {
		t.Fatal(err)
	}
	var prompts []string
	var headings []string
	for _, line := range strings.Split(string(data), "\n") {
		if heading, ok := strings.CutPrefix(line, "## "); ok {
			headings = append(headings, strings.TrimSpace(heading))
		}
		if _, prompt, ok := strings.Cut(line, "[Cần điền]"); ok {
			prompts = append(prompts, strings.Join(strings.Fields(prompt), " "))
		}
	}
	if len(headings) != len(specSections) || len(prompts) != len(specSections)+1 {
		t.Fatal("keep the template title, prompts and section rules in sync")
	}
	for i, rule := range specSections {
		if headings[i] != rule.heading {
			t.Fatalf("template heading %q must match %q", headings[i], rule.heading)
		}
	}
	return prompts
}

func validateSpecFile(path, body string, prompts []string) error {
	body = strings.ReplaceAll(body, "\r\n", "\n")
	if strings.Contains(body, "[Cần điền]") {
		return fmt.Errorf("%s still contains template prompts", path)
	}
	normalized := strings.Join(strings.Fields(body), " ")
	for _, prompt := range prompts {
		if strings.Contains(normalized, prompt) {
			return fmt.Errorf("%s still contains a template prompt: %s", path, prompt)
		}
	}
	title, _, _ := strings.Cut(body, "\n")
	if !specPath.MatchString(path) || !strings.HasPrefix(title, "# ") || strings.TrimSpace(title[2:]) == "" {
		return fmt.Errorf("%s needs a title and a lowercase slug with an optional four-digit issue prefix", path)
	}
	sections := strings.Split(body, "\n## ")[1:]
	if len(sections) != len(specSections) {
		return fmt.Errorf("%s needs %d sections, found %d", path, len(specSections), len(sections))
	}
	for i, rule := range specSections {
		heading, content, _ := strings.Cut(sections[i], "\n")
		if heading != rule.heading {
			return fmt.Errorf("%s expected ## %s, got ## %s", path, rule.heading, heading)
		}
		if !vietnamese.MatchString(content) {
			return fmt.Errorf("%s needs Vietnamese content under ## %s", path, heading)
		}
		if rule.requiredLine != nil && !rule.requiredLine.MatchString(content) {
			return fmt.Errorf("%s under ## %s: %s", path, heading, rule.hint)
		}
	}
	return nil
}

func checkSpecFile(t *testing.T, path, body string, prompts []string) {
	t.Helper()
	if err := validateSpecFile(path, body, prompts); err != nil {
		t.Error(err)
	}
}

func TestSpecFiles(t *testing.T) {
	paths, err := filepath.Glob("../../docs/specs/*.md")
	if err != nil || len(paths) == 0 {
		t.Fatal("expected task specs in docs/specs")
	}
	prompts := readTemplateFields(t)
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		checkSpecFile(t, strings.TrimPrefix(path, "../../"), string(data), prompts)
	}
}

func readGitHistory(t *testing.T, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = "../.."
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	data, err := cmd.Output()
	if err != nil {
		t.Fatalf("git %v: %v %s", args, err, stderr.String())
	}
	return string(data)
}

// Inspect the PR head, since CI normally checks out a synthetic merge commit.
func TestSpecCommit(t *testing.T) {
	base := os.Getenv("SPEC_BASE")
	if base == "" {
		t.Skip("set SPEC_BASE to check task history")
	}
	head := os.Getenv("SPEC_HEAD")
	if head == "" {
		head = "HEAD"
	}
	history := strings.Fields(readGitHistory(t, "rev-list", "--reverse", "--first-parent", base+".."+head, "--"))
	if len(history) == 0 {
		t.Fatal("no task commits found")
	}
	first := history[0]
	changes := readGitHistory(t, "diff", "--name-status", first+"^", first, "--")
	path := strings.TrimPrefix(strings.TrimSuffix(changes, "\n"), "A\t")
	if !strings.HasPrefix(changes, "A\t") || !specPath.MatchString(path) {
		t.Fatalf("first commit %s must add only docs/specs/<task>.md, got %s", first, changes)
	}
	prompts := readTemplateFields(t)
	checkSpecFile(t, path, readGitHistory(t, "show", first+":"+path), prompts)
	checkSpecFile(t, path, readGitHistory(t, "show", head+":"+path), prompts)
}
