package observability

import (
	"errors"
	"fmt"
	"strings"
	"sync"
)

// Component identifies a dependency that one connector needs to stream.
type Component string

const (
	ComponentSource   Component = "source"
	ComponentRegistry Component = "registry"
)

// FailureCode is a documented reason for being unready. Reports take a code
// instead of an error so connection details cannot reach a response.
type FailureCode string

const (
	FailureStarting          FailureCode = "starting"
	FailureStopping          FailureCode = "stopping"
	FailureSourceUnavailable FailureCode = "source_unavailable"
	FailureSourceBlocked     FailureCode = "source_blocked"
	FailureSchemaUnavailable FailureCode = "schema_unavailable"
	FailureSchemaBlocked     FailureCode = "schema_blocked"
)

// ProcessStatus holds the readiness of every connector in the process. It is
// safe for concurrent use.
type ProcessStatus struct {
	mu         sync.RWMutex
	stopping   bool
	connectors []*connectorStatus
}

type connectorStatus struct {
	name   string
	checks []*ComponentStatus
}

// ComponentStatus reports the state of one component of one connector.
type ComponentStatus struct {
	process   *ProcessStatus
	component Component
	failure   FailureCode // Empty when ready.
}

// CreateStatus returns an unready process without connectors.
func CreateStatus() *ProcessStatus {
	return &ProcessStatus{}
}

// RegisterStatus adds a component that the named connector requires. Register
// every component before serving probes. Leave out ComponentRegistry for JSON
// connectors, so a registry outage cannot affect them. The component is unready
// until SetReadyStatus is called.
func (p *ProcessStatus) RegisterStatus(connector string, component Component) (*ComponentStatus, error) {
	if strings.TrimSpace(connector) == "" || component == "" {
		return nil, errors.New("observability: connector and component are required")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	var owner *connectorStatus
	for _, c := range p.connectors {
		if c.name == connector {
			owner = c
			break
		}
	}
	if owner == nil {
		owner = &connectorStatus{name: connector}
		p.connectors = append(p.connectors, owner)
	}
	for _, check := range owner.checks {
		if check.component == component {
			return nil, fmt.Errorf("observability: component %q is already registered for connector %q", component, connector)
		}
	}
	check := &ComponentStatus{process: p, component: component, failure: FailureStarting}
	owner.checks = append(owner.checks, check)
	return check, nil
}

// SetStoppingStatus makes the process permanently unready. Call it before
// draining so traffic and rollout decisions stop relying on this process.
func (p *ProcessStatus) SetStoppingStatus() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stopping = true
}

// SetReadyStatus clears the component's failure.
func (c *ComponentStatus) SetReadyStatus() {
	c.storeFailure("")
}

// SetFailureStatus marks the component unready for the given reason.
func (c *ComponentStatus) SetFailureStatus(code FailureCode) {
	c.storeFailure(code)
}

func (c *ComponentStatus) storeFailure(code FailureCode) {
	c.process.mu.Lock()
	defer c.process.mu.Unlock()
	c.failure = code
}

type componentFailure struct {
	Component Component   `json:"component"`
	Code      FailureCode `json:"code"`
}

type connectorReport struct {
	Name     string             `json:"name"`
	Ready    bool               `json:"ready"`
	Failures []componentFailure `json:"failures,omitempty"`
}

type readinessReport struct {
	Ready bool `json:"ready"`
	// Code is set when the reason applies to the whole process.
	Code       FailureCode       `json:"code,omitempty"`
	Connectors []connectorReport `json:"connectors"`
}

// buildReport snapshots all connectors, or only the named one. It reports false
// if that connector is not registered.
func (p *ProcessStatus) buildReport(connector string) (readinessReport, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	report := readinessReport{Ready: true, Connectors: []connectorReport{}}
	for _, c := range p.connectors {
		if connector != "" && c.name != connector {
			continue
		}
		entry := connectorReport{Name: c.name}
		for _, check := range c.checks {
			if check.failure != "" {
				entry.Failures = append(entry.Failures, componentFailure{check.component, check.failure})
			}
		}
		entry.Ready = len(entry.Failures) == 0 && !p.stopping
		report.Ready = report.Ready && entry.Ready
		report.Connectors = append(report.Connectors, entry)
	}
	found := len(report.Connectors) > 0
	switch {
	case p.stopping:
		report.Ready, report.Code = false, FailureStopping
	case !found:
		report.Ready, report.Code = false, FailureStarting
	}
	return report, found || connector == ""
}
