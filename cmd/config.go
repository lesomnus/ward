// Package cmd is this app's own wiring, and it is short on purpose.
//
// Everything that does not change from one app to the next is in payday. What
// is left is here, and it is deliberately **not** hidden behind a
// `payday.Serve(cfg)`: the stack, the order of the interceptors and which
// server the wall is on are the decisions a reader of an app most needs to be
// able to see, and a framework that hid them would be hiding the only part
// worth reading.
package cmd

import (
	"github.com/lesomnus/payday/config"

	"github.com/lesomnus/ward/conf"
)

// Name is what this app is called, and it is the only place it is written.
// The environment prefix and the names of the configuration files are derived
// from it -- APPTEST_DB_DSN, apptest.yaml -- by the loader `cli` makes with it,
// so there is nothing to keep in step.
const Name = "ward"

// Config is what this app is configured with.
//
// The framework cannot own this struct, since what an app is configured with is
// the app's. What it owns is the pieces: each of these is a payday type, and
// what is written here is only which of them this app has.
type Config struct {
	Server config.ServerConfig `yaml:"server"`
	Db     config.DbConfig     `yaml:"db"`
	Otel   config.OtelConfig   `yaml:"otel"`
	Watch  config.WatchConfig  `yaml:"watch"`
	Spin   config.SpinConfig   `yaml:"spin"`

	// Http is where a browser reaches the same API: Connect and gRPC-Web over
	// HTTP, translated into the gRPC server (payday's `web`). Nothing written
	// down is no such listener, which is how Ward has always run; a page of its
	// own does not need one, a page served by the program that embeds Ward does.
	Http config.HttpConfig `yaml:"http"`

	// How long the trail keeps a row, per kind of thing. Every write this app
	// makes is recorded, and nothing else applies a window, so a deployment
	// that names none keeps all of it forever -- which is this field left
	// empty, and is the only honest default: a version upgrade is not the right
	// thing to decide how long somebody's evidence lasts.
	//
	// What the values are is what this app is regulated as, which payday cannot
	// know. `trail.Profiles` carries the sentence each number comes from.
	Audit config.AuditConfig `yaml:"audit"`

	// Ward's own blocks. Every value is written out; Ward refuses to start
	// on a missing one (conf.Ward.Validate).
	Operator  conf.Operator        `yaml:"operator"`
	Receivers conf.Receivers       `yaml:"receivers"`
	Engine    conf.Engine          `yaml:"engine"`
	Nodes     map[string]conf.Node `yaml:"nodes"`
	Providers []conf.Provider      `yaml:"providers"`
	Store     conf.Store           `yaml:"store"`
	Exporters []conf.Exporter      `yaml:"exporters"`
}

// Ward is the part of c that is Ward's own.
func (c Config) Ward() conf.Ward {
	return conf.Ward{
		Operator:  c.Operator,
		Receivers: c.Receivers,
		Engine:    c.Engine,
		Nodes:     c.Nodes,
		Providers: c.Providers,
		Store:     c.Store,
		Exporters: c.Exporters,
	}
}
