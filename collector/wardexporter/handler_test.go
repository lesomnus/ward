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
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	app "github.com/lesomnus/ward"
)

// freeAddr is an address nothing listens on, for Ward's http listener.
func freeAddr(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func start(t *testing.T, f exporter.Factory, c *Config, name string) (exporter.Logs, error) {
	t.Helper()
	ctx := context.Background()
	set := exporter.Settings{ID: component.NewIDWithName(typ, name), TelemetrySettings: componenttest.NewNopTelemetrySettings()}
	logs, err := f.CreateLogs(ctx, set, c)
	if err != nil {
		t.Fatal(err)
	}
	return logs, logs.Start(ctx, componenttest.NewNopHost())
}

func stop(t *testing.T, logs exporter.Logs) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := logs.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	res, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(body)
}

// What a distribution hands the exporter is on Ward's http listener while Ward
// runs, beside the API, which it can call on its own origin -- and goes with
// Ward.
func TestHandlerServedWhileWardRuns(t *testing.T) {
	c, _ := config(t)
	web := freeAddr(t)
	c.Ward["http"] = map[string]any{"addr": web, "allow_web": true}
	if err := c.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	page := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "a page at "+r.URL.Path)
	})

	logs, err := start(t, NewFactory(WithHandler("/", page)), c, "served")
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	if code, body := get(t, "http://"+web+"/"); code != http.StatusOK || body != "a page at /" {
		t.Fatalf("the page: %d %q", code, body)
	}
	// A route that looks like a call is the page's as well, when it is not one.
	if code, body := get(t, "http://"+web+"/ward.example/x"); code != http.StatusOK || body != "a page at /ward.example/x" {
		t.Fatalf("a route of the page: %d %q", code, body)
	}

	req, err := http.NewRequest(http.MethodPost, "http://"+web+"/ward.StatusService/Get", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connect-Protocol-Version", "1")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("the API: %v", err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusOK || !strings.Contains(string(body), `"dateStarted"`) {
		t.Fatalf("the API beside the page: %d %s", res.StatusCode, body)
	}

	stop(t, logs)
	if conn, err := net.DialTimeout("tcp", web, time.Second); err == nil {
		conn.Close()
		t.Error("still served after Ward stopped")
	}
}

// Without an http listener there is nowhere to serve it, and Ward runs all the
// same: it judges what it is sent.
func TestHandlerWithoutHTTP(t *testing.T) {
	c, addr := config(t)
	logs, err := start(t, NewFactory(WithHandler("/", http.NotFoundHandler())), c, "nowhere")
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	judging(t, logs, addr)
	stop(t, logs)
}

// Routes that clash fail the start, before Ward starts, rather than the
// Collector.
func TestHandlersThatClash(t *testing.T) {
	c, addr := config(t)
	web := freeAddr(t)
	c.Ward["http"] = map[string]any{"addr": web, "allow_web": true}
	f := NewFactory(WithHandler("/x", http.NotFoundHandler()), WithHandler("/x", http.NotFoundHandler()))

	logs, err := start(t, f, c, "clash")
	if err == nil {
		stop(t, logs)
		t.Fatal("started with two routes on one pattern")
	}
	if !strings.Contains(err.Error(), `"/x"`) {
		t.Errorf("%q does not say which pattern", err)
	}
	for _, a := range []string{addr, web} {
		if conn, err := net.DialTimeout("tcp", a, time.Second); err == nil {
			conn.Close()
			t.Errorf("Ward listens on %s", a)
		}
	}
}

// judging sends app errors until Ward has opened the rule's Issue: Ward is
// past its start, and stopping it now stops a Ward that runs.
func judging(t *testing.T, logs exporter.Logs, addr string) {
	t.Helper()
	ctx := context.Background()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	issues := app.NewIssueServiceClient(conn)
	rule := "app.error"
	deadline := time.Now().Add(10 * time.Second)
	for {
		ld := plog.NewLogs()
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("service.name", "app")
		rl.Resource().Attributes().PutStr("host.name", "n1")
		lr := rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
		lr.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
		lr.SetSeverityNumber(plog.SeverityNumberError)
		if err := logs.ConsumeLogs(ctx, ld); err != nil {
			t.Fatal(err)
		}
		res, err := issues.List(ctx, app.IssueListRequest_builder{Filters: []*app.IssueFilter{app.IssueFilter_builder{Rule: &rule}.Build()}}.Build())
		if err == nil && len(res.GetItems()) > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("Ward opened no Issue: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
