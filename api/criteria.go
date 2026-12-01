package api

import (
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"gopkg.in/yaml.v3"

	app "github.com/lesomnus/ward"
	"github.com/lesomnus/ward/def"
)

// toCriteria reads what r judges and what it calls normal out of its
// definition, so that a reader of RuleService can show a Condition's value
// beside the range it is held to without interpreting the definition again.
// An expression is taken from what the provider wrote, not from the parsed
// form, so it reads as it was written.
func toCriteria(r *def.Rule) *app.Criteria {
	b := app.Criteria_builder{}

	switch r.Kind {
	case def.KindMetric:
		if m := r.Metric; m != nil {
			b.Metric = m.Name
			if raw, ok := r.Raw["metric"].(map[string]any); ok {
				b.MetricMatch = flow(raw["match"])
			}
		}
		if v := r.Value; v != nil {
			b.Of = v.Of
			b.Window = durationpb.New(v.Window)
			b.Across = v.Across
		}
		if l := r.Limit; l != nil {
			for _, lv := range l.Levels {
				b.Levels = append(b.Levels, app.CriteriaLevel_builder{
					Name: lv.Name, Severity: lv.Severity, Above: lv.Above, Below: lv.Below,
				}.Build())
			}
			b.NormalMin, b.NormalMax = normalRange(l.Levels)
			b.Deadband = l.Deadband
			if rt := l.RelativeTo; rt != nil {
				b.RelativeToConstant = rt.Constant
				if rt.Metric != nil {
					b.RelativeToMetric = rt.Metric.Name
				}
			}
		}
		if s := r.State; s != nil {
			b.StateFrom = s.FromAttribute
			if s.FromValue {
				b.StateFrom = "value"
			}
			b.NormalStates = s.Normal
			b.AbnormalStates = s.Abnormal
			b.OtherSeverity = s.Other
		}
		activeFor(&b, r)

	case def.KindLog:
		b.Match = flow(r.Raw["match"])
		if a := r.Activate; a != nil {
			b.Count = int64(a.Count)
			if a.Within > 0 {
				b.Within = durationpb.New(a.Within)
			}
		}
		b.Release = flow(r.Raw["release"])
		b.ResolveAfter = duration(r.ResolveAfter)

	case def.KindNode:
		if a := r.Activate; a != nil {
			b.UnobservableFor = durationpb.New(a.UnobservableFor)
		}
		if s := r.Resolve; s != nil {
			b.ObservableFor = durationpb.New(s.ObservableFor)
		}

	case def.KindComposite:
		b.When = flow(r.Raw["when"])
		activeFor(&b, r)
	}

	b.SuppressWhen = flow(r.Raw["suppress_when"])
	return b.Build()
}

// normalRange is the values none of ls holds for: a level holds above its
// `above` or below its `below`, so the normal values are at most the lowest
// `above` and at least the highest `below`. A side nothing bounds is nil.
func normalRange(ls []def.Level) (lo, hi *float64) {
	for _, l := range ls {
		if l.Above != nil && (hi == nil || *l.Above < *hi) {
			v := *l.Above
			hi = &v
		}
		if l.Below != nil && (lo == nil || *l.Below > *lo) {
			v := *l.Below
			lo = &v
		}
	}
	return lo, hi
}

func activeFor(b *app.Criteria_builder, r *def.Rule) {
	if a := r.Activate; a != nil {
		b.ActivateFor = duration(a.For)
	}
	if s := r.Resolve; s != nil {
		b.ResolveFor = duration(s.For)
	}
}

func duration(d *time.Duration) *durationpb.Duration {
	if d == nil {
		return nil
	}
	return durationpb.New(*d)
}

// flow writes what a provider wrote as YAML on one line: `{severity: {gte:
// error}}` rather than an indented block. Nothing written is the empty string.
func flow(v any) string {
	if v == nil {
		return ""
	}
	var n yaml.Node
	if err := n.Encode(v); err != nil {
		return ""
	}
	inline(&n)
	b, err := yaml.Marshal(&n)
	if err != nil {
		return ""
	}
	// The encoder folds a long flow collection over lines; one line is the
	// point, and in a flow collection a line break is only a space.
	return strings.Join(strings.Fields(string(b)), " ")
}

func inline(n *yaml.Node) {
	if n.Kind == yaml.MappingNode || n.Kind == yaml.SequenceNode {
		n.Style = yaml.FlowStyle
	}
	for _, c := range n.Content {
		inline(c)
	}
}
