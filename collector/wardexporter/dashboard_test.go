package wardexporter

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/exporter"
)

// The dashboard block says nothing by default either: with an http address it
// is written, and it is served only where a browser can read Ward.
func TestDashboardIsSaid(t *testing.T) {
	yes, no := true, false
	cases := []struct {
		name      string
		http      map[string]any
		dashboard Dashboard
		refused   string
	}{
		{name: "no http, no dashboard"},
		{name: "http without a word on the dashboard", http: map[string]any{"addr": "127.0.0.1:0", "allow_web": true}, refused: "dashboard.enabled: missing"},
		{name: "a dashboard nowhere to serve", dashboard: Dashboard{Enabled: &yes}, refused: "needs ward.http.addr"},
		{name: "a dashboard that cannot read Ward", http: map[string]any{"addr": "127.0.0.1:0"}, dashboard: Dashboard{Enabled: &yes}, refused: "allow_web"},
		{name: "served", http: map[string]any{"addr": "127.0.0.1:0", "allow_web": true}, dashboard: Dashboard{Enabled: &yes}},
		{name: "http for something else", http: map[string]any{"addr": "127.0.0.1:0", "allow_web": true}, dashboard: Dashboard{Enabled: &no}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := config(t)
			if tc.http != nil {
				c.Ward["http"] = tc.http
			}
			c.Dashboard = tc.dashboard
			err := c.Validate()
			switch {
			case tc.refused == "" && err != nil:
				t.Fatalf("refused: %v", err)
			case tc.refused != "" && err == nil:
				t.Fatalf("not refused; want %q", tc.refused)
			case tc.refused != "" && !strings.Contains(err.Error(), tc.refused):
				t.Fatalf("%q does not say %q", err, tc.refused)
			}
		})
	}
}

// The page is on Ward's http listener while Ward runs, beside the API it
// reads, and goes with it.
func TestDashboardServedWhileWardRuns(t *testing.T) {
	ctx := context.Background()
	c, _ := config(t)
	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	web := free.Addr().String()
	free.Close()
	yes := true
	c.Ward["http"] = map[string]any{"addr": web, "allow_web": true}
	c.Dashboard = Dashboard{Enabled: &yes}
	if err := c.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}

	set := exporter.Settings{ID: component.NewIDWithName(typ, "dashboard"), TelemetrySettings: componenttest.NewNopTelemetrySettings()}
	logs, err := NewFactory().CreateLogs(ctx, set, c)
	if err != nil {
		t.Fatal(err)
	}
	if err := logs.Start(ctx, componenttest.NewNopHost()); err != nil {
		t.Fatalf("start: %v", err)
	}

	res, err := http.Get("http://" + web + "/")
	if err != nil {
		t.Fatalf("the page: %v", err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusOK || !strings.Contains(string(body), `<div id="root"></div>`) {
		t.Fatalf("the page: %d\n%s", res.StatusCode, body)
	}

	// What the page calls, on the same origin.
	req, err := http.NewRequest(http.MethodPost, "http://"+web+"/ward.StatusService/Get", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connect-Protocol-Version", "1")
	res, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("the API: %v", err)
	}
	body, _ = io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("the API: %d %s", res.StatusCode, body)
	}

	sctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := logs.Shutdown(sctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if conn, err := net.DialTimeout("tcp", web, time.Second); err == nil {
		conn.Close()
		t.Error("the page is still served after Ward stopped")
	}
}
