// Package dashboard is the dashboard's page, built from ts/: a separate app
// that reads Ward's API and nothing else -- what there is, what each part is
// held to, and what it reads now.
//
// Ward never serves it. A program that runs Ward and wants to show it puts
// Handler on Ward's http listener (cli.Instance.Web), beside the API on the
// same origin; the ward exporter does, when its configuration says so.
//
// The page is built and committed rather than built here, because a Collector
// distribution is built from Go modules and has no npm: `npm run build` in ts/
// writes dist/, and CI fails when what is committed differs from what ts/
// builds.
package dashboard

import (
	"embed"
	"io/fs"
	"net/http"
)

//go:embed all:dist
var dist embed.FS

// FS is the built page: index.html at its root, and the assets it loads.
func FS() fs.FS {
	sub, err := fs.Sub(dist, "dist")
	if err != nil {
		// dist is embedded, so there is nothing at run time for this to fail on.
		panic(err)
	}
	return sub
}

// Handler serves the page, from its root.
func Handler() http.Handler {
	return http.FileServerFS(FS())
}
