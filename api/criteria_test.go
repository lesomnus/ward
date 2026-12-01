package api

import (
	"testing"
	"time"

	app "github.com/lesomnus/ward"
	"github.com/lesomnus/ward/def"
)

// One rule of each shape, as the examples write them.
const criteriaRules = `
version: 1
sources: {}
rules:
  - id: motor.temperature
    kind: metric
    source: controller
    severity: warning
    metric: {name: robot.motor.temperature, match: {motor.kind: arm}}
    key: [{attribute: motor.id}]
    value: {of: last, window: 6s, across: max}
    limit:
      levels:
        - {name: hot, above: 80, severity: error}
        - {name: warm, above: 65, severity: warning}
      deadband: 2
    activate: {for: 10s}
    resolve: {for: 5s}
    operator: {ack: required, latch: false}

  - id: cycle.slow
    kind: metric
    source: controller
    severity: warning
    metric: {name: rt.cycles}
    key: []
    value: {of: rate, window: 8s, across: sum}
    limit: {levels: [{name: slow, below: 900, severity: warning}], deadband: 10}
    activate: {for: 0s}
    resolve: {for: 0s}
    operator: {ack: none, latch: false}

  - id: cooling.off_setpoint
    kind: metric
    source: cooling
    severity: warning
    metric: {name: cooling.temperature}
    key: []
    value: {of: last, window: 10s, across: avg}
    limit:
      relative_to: {metric: {name: cooling.setpoint}, value: {of: last, window: 10s, across: avg}}
      levels:
        - {name: too_hot, above: 5, severity: warning}
        - {name: too_cold, below: -5, severity: warning}
      deadband: 1
    activate: {for: 30s}
    resolve: {for: 30s}
    operator: {ack: none, latch: false}

  - id: motor.fault
    kind: metric
    source: controller
    severity: error
    metric: {name: robot.motor.state}
    key: [{attribute: motor.id}]
    value: {of: last, window: 6s, across: max}
    state:
      from: {attribute: motor.state}
      normal: [ok, "off"]
      abnormal: {disconnected: error}
      other: warning
    activate: {for: 0s}
    resolve: {for: 0s}
    operator: {ack: required, latch: false}

  - id: uplink.timeout
    kind: log
    source: uplink
    severity: warning
    match: {severity: {gte: error}, attributes: {error.type: timeout}}
    key: [{attribute: server.address}]
    activate: {count: 3, within: 10s}
    resolve_after: 30s
    on_source_restart: keep
    operator: {ack: none, latch: false}
    suppress_when: {rule: robot.unobservable}

  - id: robot.unobservable
    kind: node
    nodes: [robot-1]
    severity: error
    activate: {unobservable_for: 10s}
    resolve: {observable_for: 15s}
    operator: {ack: required, latch: false}

  - id: pipeline.degraded
    kind: composite
    scope: node
    severity: critical
    when:
      all:
        - {rule: cycle.slow}
        - any: [{rule: motor.fault}, {rule: uplink.timeout}]
    activate: {for: 5s}
    resolve: {for: 10s}
    operator: {ack: required, latch: false}
`

func criteriaOf(t *testing.T) map[string]*app.Criteria {
	t.Helper()
	f, err := def.Parse([]byte(criteriaRules))
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]*app.Criteria{}
	for _, r := range f.Rules {
		out[r.ID] = toRule(r).GetCriteria()
	}
	return out
}

func TestCriteriaOfLevels(t *testing.T) {
	cs := criteriaOf(t)

	c := cs["motor.temperature"]
	if c.GetMetric() != "robot.motor.temperature" || c.GetMetricMatch() != "{motor.kind: arm}" {
		t.Errorf("metric: %q %q", c.GetMetric(), c.GetMetricMatch())
	}
	if c.GetOf() != "last" || c.GetWindow().AsDuration() != 6*time.Second || c.GetAcross() != "max" {
		t.Errorf("value: %s %s %s", c.GetOf(), c.GetWindow().AsDuration(), c.GetAcross())
	}
	if len(c.GetLevels()) != 2 || c.GetLevels()[0].GetName() != "hot" || c.GetLevels()[0].GetAbove() != 80 ||
		c.GetLevels()[0].GetSeverity() != "error" || c.GetLevels()[0].HasBelow() {
		t.Errorf("levels: %v", c.GetLevels())
	}
	// Normal is at most the lowest `above`; nothing bounds it from below.
	if c.HasNormalMin() || !c.HasNormalMax() || c.GetNormalMax() != 65 {
		t.Errorf("normal: min %v %v, max %v %v", c.HasNormalMin(), c.GetNormalMin(), c.HasNormalMax(), c.GetNormalMax())
	}
	if !c.HasDeadband() || c.GetDeadband() != 2 {
		t.Errorf("deadband: %v", c.GetDeadband())
	}
	if c.GetActivateFor().AsDuration() != 10*time.Second || c.GetResolveFor().AsDuration() != 5*time.Second {
		t.Errorf("for: %s %s", c.GetActivateFor().AsDuration(), c.GetResolveFor().AsDuration())
	}

	c = cs["cycle.slow"]
	if !c.HasNormalMin() || c.GetNormalMin() != 900 || c.HasNormalMax() {
		t.Errorf("a lower bound: min %v, max %v", c.GetNormalMin(), c.HasNormalMax())
	}
	if c.GetMetricMatch() != "" {
		t.Errorf("no match written: %q", c.GetMetricMatch())
	}

	// A deviation: both sides bounded, around the reference.
	c = cs["cooling.off_setpoint"]
	if c.GetNormalMin() != -5 || c.GetNormalMax() != 5 || c.GetRelativeToMetric() != "cooling.setpoint" || c.HasRelativeToConstant() {
		t.Errorf("relative: [%v, %v] to %q", c.GetNormalMin(), c.GetNormalMax(), c.GetRelativeToMetric())
	}
}

func TestCriteriaOfState(t *testing.T) {
	c := criteriaOf(t)["motor.fault"]
	if c.GetStateFrom() != "motor.state" {
		t.Errorf("from: %q", c.GetStateFrom())
	}
	if n := c.GetNormalStates(); len(n) != 2 || n[0] != "ok" || n[1] != "off" {
		t.Errorf("normal: %v", n)
	}
	if a := c.GetAbnormalStates(); len(a) != 1 || a["disconnected"] != "error" {
		t.Errorf("abnormal: %v", a)
	}
	if c.GetOtherSeverity() != "warning" || len(c.GetLevels()) != 0 || c.HasNormalMin() || c.HasNormalMax() {
		t.Errorf("other %q, levels %v", c.GetOtherSeverity(), c.GetLevels())
	}
}

func TestCriteriaOfLogNodeComposite(t *testing.T) {
	cs := criteriaOf(t)

	c := cs["uplink.timeout"]
	if c.GetMatch() != "{attributes: {error.type: timeout}, severity: {gte: error}}" {
		t.Errorf("match: %q", c.GetMatch())
	}
	if c.GetCount() != 3 || c.GetWithin().AsDuration() != 10*time.Second || c.GetResolveAfter().AsDuration() != 30*time.Second {
		t.Errorf("count %d within %s resolve_after %s", c.GetCount(), c.GetWithin().AsDuration(), c.GetResolveAfter().AsDuration())
	}
	if c.GetRelease() != "" || c.GetSuppressWhen() != "{rule: robot.unobservable}" {
		t.Errorf("release %q, suppress_when %q", c.GetRelease(), c.GetSuppressWhen())
	}
	if c.GetMetric() != "" || c.HasActivateFor() {
		t.Errorf("a log rule with a metric's criteria: %v", c)
	}

	c = cs["robot.unobservable"]
	if c.GetUnobservableFor().AsDuration() != 10*time.Second || c.GetObservableFor().AsDuration() != 15*time.Second {
		t.Errorf("node: %s %s", c.GetUnobservableFor().AsDuration(), c.GetObservableFor().AsDuration())
	}

	c = cs["pipeline.degraded"]
	if c.GetWhen() != "{all: [{rule: cycle.slow}, {any: [{rule: motor.fault}, {rule: uplink.timeout}]}]}" {
		t.Errorf("when: %q", c.GetWhen())
	}
	if c.GetActivateFor().AsDuration() != 5*time.Second || c.GetResolveFor().AsDuration() != 10*time.Second {
		t.Errorf("for: %s %s", c.GetActivateFor().AsDuration(), c.GetResolveFor().AsDuration())
	}
}
