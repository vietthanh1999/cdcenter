package specs_test

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var specPath = regexp.MustCompile(`^docs/specs/[a-z0-9]+(-[a-z0-9]+)*\.md$`)
var vietnamese = regexp.MustCompile(`(?i)[àáăâãđèéêìíòóôõơùúưýạ-ỹ]`)

func checkSpecFile(t *testing.T, path, body string) {
	t.Helper()
	body = strings.ReplaceAll(body, "\r\n", "\n")
	if strings.Contains(body, "[Cần điền]") {
		t.Errorf("%s still contains template prompts", path)
	}
	title, _, _ := strings.Cut(body, "\n")
	if !specPath.MatchString(path) || !strings.HasPrefix(title, "# ") || strings.TrimSpace(title[2:]) == "" {
		t.Errorf("%s needs a lowercase task slug and a title", path)
	}
	for _, heading := range []string{"Bối cảnh", "Mục tiêu và phạm vi", "Hành vi mong đợi", "Tiêu chí nghiệm thu", "Kế hoạch kiểm thử"} {
		_, rest, found := strings.Cut(body, "\n## "+heading+"\n")
		section, _, _ := strings.Cut(rest, "\n## ")
		if !found || !vietnamese.MatchString(section) {
			t.Errorf("%s needs Vietnamese content under ## %s", path, heading)
		}
	}
}

func TestSpecFiles(t *testing.T) {
	paths, err := filepath.Glob("../../docs/specs/*.md")
	if err != nil || len(paths) == 0 {
		t.Fatal("expected task specs in docs/specs")
	}
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		checkSpecFile(t, strings.TrimPrefix(path, "../../"), string(data))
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
	checkSpecFile(t, path, readGitHistory(t, "show", first+":"+path))
	checkSpecFile(t, path, readGitHistory(t, "show", head+":"+path))
}
