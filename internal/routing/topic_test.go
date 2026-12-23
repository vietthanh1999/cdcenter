package routing_test

import (
	"strings"
	"testing"

	"github.com/vietthanh1999/cdconnector/internal/routing"
)

func TestResolveTopic(t *testing.T) {
	for _, tc := range []struct{ pattern, aggregate, want string }{
		{"commerce.{{aggregate_type}}.events.v1", "order", "commerce.order.events.v1"},
		{"billing-{{aggregate_type}}_v2", "Invoice.Item_2", "billing-Invoice.Item_2_v2"},
		{"{{aggregate_type}}", "line-item", "line-item"},
		{"a{{aggregate_type}}", "b" + strings.Repeat("c", 247), "ab" + strings.Repeat("c", 247)},
	} {
		template, err := routing.ParseTopicTemplate(tc.pattern)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := template.ResolveTopic(tc.aggregate); err != nil || got != tc.want {
			t.Errorf("ResolveTopic(%q) = %q, %v, want %q", tc.aggregate, got, err, tc.want)
		}
	}
}

func TestInvalidTopicTemplate(t *testing.T) {
	for _, pattern := range []string{
		"",
		"fixed",
		"{{schema}}.{{table}}",
		"{{aggregate_type}}.{{table}}",
		"{{aggregate_type}}{{aggregate_type}}",
		"{{ aggregate_type }}",
		"bad/name.{{aggregate_type}}",
		"{{aggregate_type}}\n", strings.Repeat("x", 249) + "{{aggregate_type}}",
	} {
		if _, err := routing.ParseTopicTemplate(pattern); err == nil {
			t.Errorf("accepted template %q", pattern)
		}
	}
}

func TestInvalidTopicName(t *testing.T) {
	for _, tc := range []struct{ pattern, aggregate string }{
		{"{{aggregate_type}}", "."},
		{".{{aggregate_type}}", "."},
		{"prefix.{{aggregate_type}}", ""},
		{"{{aggregate_type}}", " order"},
		{"{{aggregate_type}}", "order\n"},
		{"{{aggregate_type}}", "đơn"},
		{"{{aggregate_type}}", "order/paid"},
		{"x{{aggregate_type}}", strings.Repeat("a", 249)},
	} {
		template, err := routing.ParseTopicTemplate(tc.pattern)
		if err != nil {
			t.Fatal(err)
		}
		if name, err := template.ResolveTopic(tc.aggregate); err == nil || name != "" {
			t.Errorf("accepted %q as %q", tc.aggregate, name)
		}
	}
}
