// Package wardexporter is Ward as an OpenTelemetry Collector exporter (design
// §8.4): built into a Collector, it takes what the Collector's pipelines end
// with and evaluates it, and serves Ward's API, from inside the Collector.
//
// It hands Ward what it is given and returns at once, with no error, ever: a
// Collector can pass an exporter's error back to the apps that sent the
// signal. What Ward cannot take in is dropped and counted, and the canaries
// dropped with it are how Ward knows.
//
// A logs and a metrics exporter of the same name are one Ward.
//
// Ward answers a browser on its http listener (ward.http) and serves no page
// there. A Collector distribution that builds this exporter in can hand it
// handlers to serve beside the API -- a dashboard of its own, say
// (WithHandler).
package wardexporter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"

	"github.com/lesomnus/otx/log"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.uber.org/zap"
	"go.uber.org/zap/exp/zapslog"

	"github.com/lesomnus/ward/cli"
)

var typ = component.MustNewType("ward")

// Option is what a Collector distribution adds to the exporter it builds in.
type Option func(*options)

type options struct {
	routes []route
}

type route struct {
	pattern string
	handler http.Handler
}

// WithHandler serves h at pattern on Ward's http listener (ward.http.addr),
// beside Ward's API, from when Ward starts until it stops. A page that reads
// the API from there reads it from its own origin, so ward.http names no
// origins for it.
//
// The pattern is an http.ServeMux pattern, `/` included: Ward's calls are
// told apart before the routes are (payday's web), so none of the routes is
// Ward's. Two that clash fail the exporter's start. A Ward with no http
// listener serves none of them, and says so in its log.
func WithHandler(pattern string, h http.Handler) Option {
	return func(o *options) {
		o.routes = append(o.routes, route{pattern: pattern, handler: h})
	}
}

// NewFactory answers with the factory of the `ward` exporter, with what a
// distribution adds to it. ocb's generated code calls it with nothing.
func NewFactory(opts ...Option) exporter.Factory {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	return exporter.NewFactory(typ,
		func() component.Config { return &Config{} },
		exporter.WithLogs(func(_ context.Context, set exporter.Settings, c component.Config) (exporter.Logs, error) {
			return &wardExporter{w: acquire(set.ID, c.(*Config), set.Logger, o.routes)}, nil
		}, component.StabilityLevelDevelopment),
		exporter.WithMetrics(func(_ context.Context, set exporter.Settings, c component.Config) (exporter.Metrics, error) {
			return &wardExporter{w: acquire(set.ID, c.(*Config), set.Logger, o.routes)}, nil
		}, component.StabilityLevelDevelopment),
	)
}

// shared is the one Ward the exporters of a name are.
type shared struct {
	id     component.ID
	cfg    *Config
	logger *zap.Logger
	routes []route

	mu      sync.Mutex
	started int
	inst    *cli.Instance
}

var (
	mu    sync.Mutex
	wards = map[component.ID]*shared{}
)

func acquire(id component.ID, c *Config, logger *zap.Logger, routes []route) *shared {
	mu.Lock()
	defer mu.Unlock()
	w, ok := wards[id]
	if !ok {
		w = &shared{id: id, cfg: c, logger: logger, routes: routes}
		wards[id] = w
	}
	return w
}

func (w *shared) start(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.started++
	if w.inst != nil {
		return nil
	}
	c, err := w.cfg.load()
	if err != nil {
		w.started--
		return err
	}
	if err := w.check(); err != nil {
		w.started--
		return err
	}
	ctx = log.Into(context.WithoutCancel(ctx), slog.New(zapslog.NewHandler(w.logger.Core())))
	inst, err := cli.Start(ctx, c, w.cfg.QueueSize)
	if err != nil {
		w.started--
		return err
	}
	if err := w.serve(inst); err != nil {
		w.started--
		return errors.Join(err, inst.Shutdown(ctx))
	}
	w.inst = inst
	return nil
}

// check tries the distribution's routes on a mux of their own, so that two
// that clash fail the start before Ward starts rather than after.
func (w *shared) check() error {
	m := http.NewServeMux()
	for _, r := range w.routes {
		if err := handle(m, r); err != nil {
			return err
		}
	}
	return nil
}

// serve puts the distribution's routes on inst's http listener.
func (w *shared) serve(inst *cli.Instance) error {
	if len(w.routes) == 0 {
		return nil
	}
	if inst.Web == nil {
		w.logger.Info("ward.http.addr is not set: what this Collector serves beside Ward's API is not served", zap.Int("routes", len(w.routes)))
		return nil
	}
	for _, r := range w.routes {
		if err := handle(inst.Web, r); err != nil {
			return err
		}
	}
	return nil
}

// handle is http.ServeMux.Handle, which panics on a pattern it cannot take:
// one that is malformed, or that clashes with one it has.
func handle(m interface{ Handle(string, http.Handler) }, r route) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("serving %q beside Ward's API: %v", r.pattern, p)
		}
	}()
	m.Handle(r.pattern, r.handler)
	return nil
}

func (w *shared) stop(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.started == 0 {
		return nil
	}
	w.started--
	if w.started > 0 || w.inst == nil {
		return nil
	}
	err := w.inst.Shutdown(ctx)
	w.inst = nil
	mu.Lock()
	delete(wards, w.id)
	mu.Unlock()
	return err
}

func (w *shared) sink() *cli.Instance {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.inst
}

type wardExporter struct {
	w       *shared
	started bool
}

func (x *wardExporter) Start(ctx context.Context, _ component.Host) error {
	if err := x.w.start(ctx); err != nil {
		return err
	}
	x.started = true
	return nil
}

func (x *wardExporter) Shutdown(ctx context.Context) error {
	if !x.started {
		return nil
	}
	x.started = false
	return x.w.stop(ctx)
}

func (x *wardExporter) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{MutatesData: false}
}

// ConsumeLogs hands the logs to Ward. It never fails.
func (x *wardExporter) ConsumeLogs(ctx context.Context, ld plog.Logs) error {
	if i := x.w.sink(); i != nil {
		i.Sink.ConsumeLogs(ctx, ld)
	}
	return nil
}

// ConsumeMetrics hands the metrics to Ward. It never fails.
func (x *wardExporter) ConsumeMetrics(ctx context.Context, md pmetric.Metrics) error {
	if i := x.w.sink(); i != nil {
		i.Sink.ConsumeMetrics(ctx, md)
	}
	return nil
}
