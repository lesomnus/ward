package wardexporter

import (
	"errors"
	"fmt"
	"os"

	"github.com/lesomnus/xli/cfg"
	"gopkg.in/yaml.v3"

	pdconfig "github.com/lesomnus/payday/config"

	"github.com/lesomnus/ward/cmd"
)

// Config is the exporter's block of a Collector's configuration.
//
// Nothing has a default: the default configuration is empty, and Validate
// refuses what was left out, as `ward serve` does.
type Config struct {
	// QueueSize is how many of the pipeline's hand-overs Ward holds before it
	// drops what comes next. What it drops shows as a gap in the canaries.
	QueueSize int `mapstructure:"queue_size"`

	// Ward is Ward's static configuration -- what a ward.yaml holds -- but its
	// receivers: the Collector's own deliver the signals.
	Ward map[string]any `mapstructure:"ward"`

	// Dashboard is whether the dashboard's page is served at / on Ward's http
	// listener (ward.http), beside the API. The page is a separate app that
	// reads Ward's API and nothing else (package dashboard); this only serves
	// it, from when Ward starts until it stops.
	Dashboard Dashboard `mapstructure:"dashboard"`
}

// Dashboard is the exporter's dashboard block.
type Dashboard struct {
	// Enabled has no default either. With an http address it is written,
	// true or false: whether a browser that opens the address finds a page is
	// said, not assumed. Without one there is nowhere to serve it.
	Enabled *bool `mapstructure:"enabled"`
}

func (d Dashboard) on() bool {
	return d.Enabled != nil && *d.Enabled
}

// check says what the http listener has to be for d.
func (d Dashboard) check(h pdconfig.HttpConfig) error {
	switch {
	case h.Serves() && d.Enabled == nil:
		return errors.New("dashboard.enabled: missing; ward.http.addr serves a browser, so say whether the dashboard is served there")
	case d.on() && !h.Serves():
		return errors.New("dashboard.enabled: true needs ward.http.addr, where the page is served")
	case d.on() && !h.AllowWeb:
		return errors.New("dashboard.enabled: true needs ward.http.allow_web: true, which the page reads Ward through")
	}
	return nil
}

// Validate checks the block as Ward checks its configuration.
func (c *Config) Validate() error {
	var errs []error
	if c.QueueSize <= 0 {
		errs = append(errs, errors.New("queue_size: missing or not positive"))
	}
	if w, err := c.load(); err != nil {
		errs = append(errs, err)
	} else if err := c.Dashboard.check(w.Http); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// load reads the ward block with the loader `ward serve` reads its file with.
func (c *Config) load() (cmd.Config, error) {
	if len(c.Ward) == 0 {
		return cmd.Config{}, errors.New("ward: missing")
	}
	b, err := yaml.Marshal(c.Ward)
	if err != nil {
		return cmd.Config{}, fmt.Errorf("ward: %w", err)
	}
	f, err := os.CreateTemp("", "ward-*.yaml")
	if err != nil {
		return cmd.Config{}, err
	}
	defer os.Remove(f.Name())
	if _, err := f.Write(b); err != nil {
		f.Close()
		return cmd.Config{}, err
	}
	if err := f.Close(); err != nil {
		return cmd.Config{}, err
	}
	s, err := cfg.NewFile[cmd.Config](f.Name()).Read()
	if err != nil {
		return cmd.Config{}, fmt.Errorf("ward: %w", err)
	}
	if err := s.Config.Ward().ValidateEmbedded(); err != nil {
		return cmd.Config{}, fmt.Errorf("ward:\n%w", err)
	}
	return *s.Config, nil
}
