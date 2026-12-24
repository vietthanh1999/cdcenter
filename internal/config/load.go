package config

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"

	"go.yaml.in/yaml/v3"
)

// LoadConfig reads one YAML document without including configuration values in errors.
func LoadConfig(path string) (*Config, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open configuration: %w", err)
	}
	defer file.Close()

	decoder := yaml.NewDecoder(file)
	var doc yaml.Node
	if err := decoder.Decode(&doc); err == io.EOF {
		return nil, fmt.Errorf("%s: empty configuration", path)
	} else if err != nil {
		return nil, fmt.Errorf("%s: malformed YAML", path)
	}
	if err := decoder.Decode(new(yaml.Node)); err != io.EOF {
		return nil, fmt.Errorf("%s: expected a single YAML document", path)
	}
	if doc.Content[0].Kind != yaml.MappingNode {
		return nil, fmt.Errorf("%s: expected a YAML mapping", path)
	}
	if err := expandValues(&doc); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	// Node.Decode ignores unknown fields. Re-encode the expanded YAML tree
	// so KnownFields applies without interpolating secrets into YAML source.
	expanded, err := yaml.Marshal(&doc)
	if err != nil {
		return nil, fmt.Errorf("%s: invalid configuration values", path)
	}
	strict := yaml.NewDecoder(bytes.NewReader(expanded))
	strict.KnownFields(true)
	var cfg Config
	if err := strict.Decode(&cfg); err != nil {
		// YAML type errors may quote the offending value, including a DSN.
		return nil, fmt.Errorf("%s: invalid YAML configuration, check field types, unknown fields and duplicate keys", path)
	}
	for i := range cfg.Connectors {
		if cfg.Connectors[i].Serialization.Format == "" {
			cfg.Connectors[i].Serialization.Format = DefaultFormat
		}
	}
	return &cfg, nil
}

var variable = regexp.MustCompile(`\$\{[A-Za-z_][A-Za-z0-9_]*\}`)

// Expand scalar values after parsing so secrets cannot introduce YAML structure.
func expandValues(node *yaml.Node) error {
	for i, child := range node.Content {
		if node.Kind == yaml.MappingNode && i%2 == 0 {
			// Reject legacy lists even when a new table setting is also present.
			if child.Value == "tables" {
				return fmt.Errorf("line %d: source.tables is unsupported, use source.table for one outbox", child.Line)
			}
			continue
		}
		if err := expandValues(child); err != nil {
			return err
		}
	}
	if node.Kind != yaml.ScalarNode {
		return nil
	}
	if strings.Contains(node.Value, "${") {
		var err error
		node.Value = variable.ReplaceAllStringFunc(node.Value, func(ref string) string {
			name := ref[2 : len(ref)-1]
			value, ok := os.LookupEnv(name)
			if !ok {
				err = fmt.Errorf("line %d: environment variable %s is not set", node.Line, name)
			}
			return value
		})
		if node.Style == 0 {
			// Resolve plain scalars again for numeric and boolean settings.
			node.Tag = ""
		}
		if err != nil {
			return err
		}
	}
	// No configuration setting takes a floating-point number. Preserve its
	// spelling for string fields and prevent yaml.v3 from truncating it into ints.
	if node.ShortTag() == "!!float" {
		node.Tag = "!!str"
		node.Style = yaml.DoubleQuotedStyle
	}
	return nil
}
