// Package routing maps logical aggregate types to Kafka topics.
package routing

import (
	"errors"
	"regexp"
	"strings"
)

const maxTopicLength = 249

var topicCharacters = regexp.MustCompile(`^[-.a-zA-Z0-9_]*$`)

// TopicTemplate holds the literal portions on either side of the aggregate type.
type TopicTemplate struct {
	prefix, suffix string
}

// ParseTopicTemplate checks the static parts once, leaving room for a nonempty aggregate type.
func ParseTopicTemplate(pattern string) (TopicTemplate, error) {
	prefix, suffix, ok := strings.Cut(pattern, "{{aggregate_type}}")
	if !ok || !topicCharacters.MatchString(prefix) || !topicCharacters.MatchString(suffix) {
		return TopicTemplate{}, errors.New("sink.topic_template: expected exactly one {{aggregate_type}} with optional Kafka topic prefix and suffix")
	}
	if len(prefix)+len(suffix) >= maxTopicLength {
		return TopicTemplate{}, errors.New("sink.topic_template: no room for an aggregate type within 249 characters")
	}
	return TopicTemplate{prefix: prefix, suffix: suffix}, nil
}

// ResolveTopic preserves the supplied spelling so distinct inputs cannot silently merge.
func (t TopicTemplate) ResolveTopic(aggregateType string) (string, error) {
	if len(aggregateType) > maxTopicLength-len(t.prefix)-len(t.suffix) {
		return "", errors.New("kafka: rendered topic exceeds 249 characters")
	}
	if aggregateType == "" || !topicCharacters.MatchString(aggregateType) {
		return "", errors.New("kafka: aggregate_type must be nonempty and contain only ASCII letters, digits, dots, underscores or hyphens")
	}
	name := t.prefix + aggregateType + t.suffix
	if name == "." || name == ".." {
		return "", errors.New("kafka: rendered topic cannot consist of one or two dots")
	}
	return name, nil
}

// MatchesTopic checks whether a concrete destination is reachable by this template.
func (t TopicTemplate) MatchesTopic(topic string) bool {
	aggregate := strings.TrimSuffix(strings.TrimPrefix(topic, t.prefix), t.suffix)
	resolved, err := t.ResolveTopic(aggregate)
	return err == nil && resolved == topic
}
