package specs_test

import (
	"os"
	"strings"
	"testing"
)

func TestSpecValidation(t *testing.T) {
	data, err := os.ReadFile("../../docs/spec-template.md")
	if err != nil {
		t.Fatal(err)
	}
	template := string(data)
	example, err := os.ReadFile("../../docs/specs/project-guardrails.md")
	if err != nil {
		t.Fatal(err)
	}
	valid := strings.ReplaceAll(string(example), "- [x] ", "- [ ] ")
	stripped := strings.ReplaceAll(template, "[Cần điền] ", "")
	prompts := readTemplateFields(t)
	prompt := prompts[len(prompts)-1]
	for _, tc := range []struct {
		name, body string
		valid      bool
	}{
		{"template", template, false},
		{"stripped prompts", stripped, false},
		{"one leftover prompt", valid + "\n" + prompt, false},
		{"complete", valid, true},
		{"CRLF", strings.ReplaceAll(valid, "\n", "\r\n"), true},
		{"missing section", strings.Replace(valid, "## 6. Phạm vi loại trừ", "", 1), false},
		{"duplicate", valid + "\n## 9. Rủi ro và khả năng tương thích\nTrùng mục.", false},
		{"reordered", strings.NewReplacer("## 3. User Stories", "## 4. Hành vi mong đợi", "## 4. Hành vi mong đợi", "## 3. User Stories").Replace(valid), false},
		{"empty", strings.Split(valid, "## 9.")[0] + "## 9. Rủi ro và khả năng tương thích\n", false},
		{"english", strings.Split(valid, "## 9.")[0] + "## 9. Rủi ro và khả năng tương thích\nNo changes.", false},
		{"missing story", strings.ReplaceAll(valid, "\n1. ", "\n- "), false},
		{"missing criterion", strings.ReplaceAll(valid, "- [ ] ", "- "), false},
		{"verified", strings.Replace(valid, "- [ ] ", "- [x] ", 1), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := validateSpecFile("docs/specs/sample.md", tc.body, prompts); (err == nil) != tc.valid {
				t.Fatalf("want valid=%t, validation error=%v", tc.valid, err)
			}
		})
	}
}

func TestSpecFileNames(t *testing.T) {
	for _, tc := range []struct {
		name  string
		valid bool
	}{
		{"0001-go-module.md", true},
		{"0010-logical-slot.md", true},
		{"backfill-feature-specs.md", true},
		{"1-go-module.md", false},
		{"10-logical-slot.md", false},
		{"001-topic.md", false},
		{"0001.md", false},
	} {
		if specPath.MatchString("docs/specs/"+tc.name) != tc.valid {
			t.Errorf("unexpected spec filename validation for %s", tc.name)
		}
	}
}
