package cli_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/lesomnus/payday/config"

	app "github.com/lesomnus/ward"
	"github.com/lesomnus/ward/cli"
	"github.com/lesomnus/ward/cmd"
	"github.com/lesomnus/ward/conf"
)

const onceRules = `
version: 1
sources:
  app:
    liveness: none
rules:
  - id: app.error
    kind: log
    source: app
    severity: error
    match: {severity: {gte: error}}
    key: []
    activate: {count: 1}
    forget_after: 1h
    operator: {ack: none, latch: false}
`

// embedded is a configuration of Ward inside another program, on a database
// in dir, serving its API on the address answered.
func embedded(t *testing.T, dir string) (cmd.Config, string) {
	t.Helper()
	rules := filepath.Join(dir, "app.yaml")
	if err := os.WriteFile(rules, []byte(onceRules), 0o644); err != nil {
		t.Fatal(err)
	}
	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := free.Addr().String()
	free.Close()

	var c cmd.Config
	c.Server.Addr = addr
	c.Db.Driver = "sqlite3"
	c.Db.Dsn = "file:" + filepath.Join(dir, "ward.db") + "?_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)"
	c.Watch.Broker = "none"
	c.Spin.Lease = "local"
	c.Operator = conf.Operator{MaxShelve: time.Hour}
	c.Engine = conf.Engine{
		Tick: 100 * time.Millisecond, EvalLag: conf.EvalLag{Log: 200 * time.Millisecond, Metric: 300 * time.Millisecond},
		RecoveryWindow: 10 * time.Second, Checkpoint: time.Second,
		Gate: conf.Gate{Hold: time.Second, UnobservableToStale: 5 * time.Second, Canary: conf.Canary{
			Interval: 100 * time.Millisecond, Timeout: time.Second, MaxRTT: 500 * time.Millisecond, CheckWindow: time.Second, MaxMissing: 1,
		}},
		Limits: conf.Limits{KeysPerRule: 10, NewIssuesPerRulePerMinute: 10},
	}
	c.Nodes = map[string]conf.Node{"n1": {Match: map[string]string{"host.name": "n1"}, Collector: "127.0.0.1:1"}}
	c.Providers = []conf.Provider{{Name: "app", Type: "file", Path: rules, PollInterval: time.Second, Debounce: 50 * time.Millisecond}}
	c.Store = conf.Store{Retention: time.Hour}
	return c, addr
}

// Ward inside another program: no receiver of its own, what the program hands
// Instance.Sink is evaluated, and the API answers on its address.
func TestStart(t *testing.T) {
	ctx := context.Background()
	c, addr := embedded(t, t.TempDir())

	c.Receivers.OTLP = &conf.OTLP{GRPC: &conf.Endpoint{Endpoint: "127.0.0.1:0"}, MaxRequestBytes: 1, QueueSize: 1}
	if _, err := cli.Start(ctx, c, 16); err == nil {
		t.Fatal("started with a receiver of its own inside another program")
	}
	c.Receivers.OTLP = nil

	i, err := cli.Start(ctx, c, 16)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() {
		sctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := i.Shutdown(sctx); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	}()
	if i.Web != nil {
		t.Error("a browser's listener without an http address")
	}

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	issues := app.NewIssueServiceClient(conn)

	waitIssue(t, issues, i, "app.error")
}

// A browser reaches the same API on the http address -- a Connect call is a
// POST of JSON that says it is one -- and the program that embeds Ward serves
// its own routes beside it.
func TestStartServesABrowser(t *testing.T) {
	ctx := context.Background()
	c, addr := embedded(t, t.TempDir())
	web := freeAddr(t)
	c.Http = config.HttpConfig{Addr: web, AllowWeb: true}
	i, err := cli.Start(ctx, c, 16)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	if i.Web == nil {
		t.Fatal("no browser's listener on an http address")
	}
	i.Web.HandleFunc("/hello", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("page")) })

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	waitIssue(t, app.NewIssueServiceClient(conn), i, "app.error")

	req, err := http.NewRequest(http.MethodPost, "http://"+web+"/ward.IssueService/List", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connect-Protocol-Version", "1")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("connect call: %v", err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusOK || !strings.HasPrefix(res.Header.Get("Content-Type"), "application/json") {
		t.Fatalf("connect call: %d %s: %s", res.StatusCode, res.Header.Get("Content-Type"), body)
	}
	if !strings.Contains(string(body), `"app.error"`) {
		t.Fatalf("connect call: the open issue is not in %s", body)
	}

	res, err = http.Get("http://" + web + "/hello")
	if err != nil {
		t.Fatalf("the embedder's route: %v", err)
	}
	body, _ = io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusOK || string(body) != "page" {
		t.Fatalf("the embedder's route: %d %q", res.StatusCode, body)
	}

	sctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := i.Shutdown(sctx); err != nil {
		t.Errorf("shutdown: %v", err)
	}
	if conn, err := net.DialTimeout("tcp", web, time.Second); err == nil {
		conn.Close()
		t.Error("the browser's listener is still open after shutdown")
	}
}

// A Follow never ends on its own, and Ward stops all the same: what is open
// when the grace is over is cut.
func TestShutdownCutsAFollow(t *testing.T) {
	ctx := context.Background()
	c, addr := embedded(t, t.TempDir())
	i, err := cli.Start(ctx, c, 16)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	waitIssue(t, app.NewIssueServiceClient(conn), i, "app.error")

	sctx, cancel := context.WithTimeout(ctx, cmd.Stop.Limit()+2*time.Second)
	defer cancel()
	follow, err := app.NewIssueEventServiceClient(conn).Follow(sctx, app.IssueEventFollowRequest_builder{}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := follow.Recv(); err != nil {
		t.Fatalf("follow: %v", err)
	}

	if err := i.Shutdown(sctx); err != nil {
		t.Errorf("shutdown with a Follow open: %v", err)
	}
	for err == nil {
		_, err = follow.Recv()
	}
	if status.Code(err) == codes.DeadlineExceeded {
		t.Errorf("the Follow was not cut: %v", err)
	}
}

// server.tls holds the browser's listener as it holds the gRPC one.
func TestStartServesABrowserOverTLS(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	c, _ := embedded(t, dir)

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	crt := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, IsCA: true, BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, crt, crt, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPem := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	crtFile, keyFile := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	if err := errors.Join(
		os.WriteFile(crtFile, certPem, 0o600),
		os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}), 0o600),
	); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(c.Server.Tls.Cert.SetFile(crtFile), c.Server.Tls.Key.SetFile(keyFile)); err != nil {
		t.Fatal(err)
	}
	web := freeAddr(t)
	c.Http = config.HttpConfig{Addr: web, AllowWeb: true}

	i, err := cli.Start(ctx, c, 16)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	defer func() {
		sctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := i.Shutdown(sctx); err != nil {
			t.Errorf("shutdown: %v", err)
		}
	}()
	i.Web.HandleFunc("/hello", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("page")) })

	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(certPem)
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}}}
	defer client.CloseIdleConnections()
	res, err := client.Get("https://" + web + "/hello")
	if err != nil {
		t.Fatalf("over TLS: %v", err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusOK || string(body) != "page" {
		t.Errorf("over TLS: %d %q", res.StatusCode, body)
	}
	if res, err := http.Get("http://" + web + "/hello"); err == nil {
		res.Body.Close()
		if res.StatusCode == http.StatusOK {
			t.Error("the browser's listener serves plain text beside a certificate")
		}
	}
}

// freeAddr is a loopback address nothing listens on, for now.
func freeAddr(t *testing.T) string {
	t.Helper()
	free, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer free.Close()
	return free.Addr().String()
}

// appError hands Ward an ERROR record of the app on n1, as a Collector would.
func appError(t *testing.T, i *cli.Instance) {
	t.Helper()
	{
		ctx := context.Background()
		ld := plog.NewLogs()
		rl := ld.ResourceLogs().AppendEmpty()
		rl.Resource().Attributes().PutStr("service.name", "app")
		rl.Resource().Attributes().PutStr("host.name", "n1")
		lr := rl.ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
		lr.SetTimestamp(pcommon.NewTimestampFromTime(time.Now()))
		lr.SetSeverityNumber(plog.SeverityNumberError)
		if err := i.Sink.ConsumeLogs(ctx, ld); err != nil {
			t.Fatalf("the sink failed its caller: %v", err)
		}
	}
}

// waitIssue sends app errors until the rule's Issue is open, and answers it.
func waitIssue(t *testing.T, issues app.IssueServiceClient, i *cli.Instance, rule string) *app.Issue {
	t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(10 * time.Second)
	for {
		// Until the provider's rules are in, a record matches nothing.
		appError(t, i)
		res, err := issues.List(ctx, app.IssueListRequest_builder{Filters: []*app.IssueFilter{app.IssueFilter_builder{Rule: &rule}.Build()}}.Build())
		if err == nil && len(res.GetItems()) > 0 {
			if s := res.GetItems()[0].GetState(); s != "active" {
				t.Fatalf("state %s", s)
			}
			return res.GetItems()[0]
		}
		if time.Now().After(deadline) {
			t.Fatalf("no issue: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// What operators did is in the Store, and Ward carries on with it after a
// restart: an acknowledgement, a shelve, a Condition out of service.
func TestOperatorStateSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	c, addr := embedded(t, t.TempDir())
	c.Spin.Lease = "local"

	start := func() (*cli.Instance, *grpc.ClientConn) {
		i, err := cli.Start(ctx, c, 16)
		if err != nil {
			t.Fatalf("start: %v", err)
		}
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		return i, conn
	}
	stop := func(i *cli.Instance, conn *grpc.ClientConn) {
		conn.Close()
		sctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := i.Shutdown(sctx); err != nil {
			t.Fatalf("shutdown: %v", err)
		}
	}

	i, conn := start()
	issues := app.NewIssueServiceClient(conn)
	conds := app.NewConditionServiceClient(conn)
	is := waitIssue(t, issues, i, "app.error")
	if _, err := issues.Acknowledge(ctx, app.IssueAcknowledgeRequest_builder{Ref: app.IssueRef_builder{Id: is.GetId()}.Build()}.Build()); err != nil {
		t.Fatalf("ack: %v", err)
	}
	ref := app.ConditionRef_builder{Rule: "app.error", Node: "n1"}.Build()
	if _, err := conds.Shelve(ctx, app.ConditionShelveRequest_builder{Ref: ref, Mode: "timed", Duration: durationpb.New(time.Hour)}.Build()); err != nil {
		t.Fatalf("shelve: %v", err)
	}
	if _, err := conds.RemoveFromService(ctx, app.ConditionRemoveFromServiceRequest_builder{Ref: ref}.Build()); err != nil {
		t.Fatalf("out of service: %v", err)
	}
	stop(i, conn)

	i, conn = start()
	defer stop(i, conn)
	issues = app.NewIssueServiceClient(conn)
	conds = app.NewConditionServiceClient(conn)
	all := true
	got, err := issues.Get(ctx, app.IssueGetRequest_builder{Ref: app.IssueRef_builder{Id: is.GetId()}.Build(), Select: app.IssueSelect_builder{All: &all}.Build()}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if !got.GetAcked() || !got.GetShelved() || !got.GetOutOfService() || got.GetState() != "active" {
		t.Errorf("after the restart: acked %v shelved %v oos %v state %s", got.GetAcked(), got.GetShelved(), got.GetOutOfService(), got.GetState())
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		cv, err := conds.Get(ctx, app.ConditionGetRequest_builder{Ref: ref}.Build())
		if err == nil && cv.GetShelved() && cv.GetOutOfService() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the condition after the restart: %v %v", cv, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if _, err := issues.Acknowledge(ctx, app.IssueAcknowledgeRequest_builder{Ref: app.IssueRef_builder{Id: is.GetId()}.Build()}.Build()); err == nil {
		t.Error("acknowledged again after the restart")
	}
}

// A one_shot shelve lasts until its Issue closes, and a Ward that was down
// longer than the recovery window closes it: the shelve goes with the Issue,
// and what else the operator set stays.
func TestOneShotShelveEndsWithTheIssueALongGapCloses(t *testing.T) {
	ctx := context.Background()
	c, addr := embedded(t, t.TempDir())
	c.Engine.RecoveryWindow = 500 * time.Millisecond

	start := func() (*cli.Instance, *grpc.ClientConn) {
		i, err := cli.Start(ctx, c, 16)
		if err != nil {
			t.Fatalf("start: %v", err)
		}
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		return i, conn
	}
	stop := func(i *cli.Instance, conn *grpc.ClientConn) {
		conn.Close()
		sctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := i.Shutdown(sctx); err != nil {
			t.Fatalf("shutdown: %v", err)
		}
	}

	i, conn := start()
	issues := app.NewIssueServiceClient(conn)
	conds := app.NewConditionServiceClient(conn)
	is := waitIssue(t, issues, i, "app.error")
	ref := app.ConditionRef_builder{Rule: "app.error", Node: "n1"}.Build()
	if _, err := conds.Shelve(ctx, app.ConditionShelveRequest_builder{Ref: ref, Mode: "one_shot"}.Build()); err != nil {
		t.Fatalf("shelve: %v", err)
	}
	if _, err := conds.RemoveFromService(ctx, app.ConditionRemoveFromServiceRequest_builder{Ref: ref}.Build()); err != nil {
		t.Fatalf("out of service: %v", err)
	}
	stop(i, conn)

	time.Sleep(2 * c.Engine.RecoveryWindow)

	i, conn = start()
	defer func() { stop(i, conn) }()
	issues = app.NewIssueServiceClient(conn)
	conds = app.NewConditionServiceClient(conn)
	all := true
	deadline := time.Now().Add(10 * time.Second)
	for {
		// The API answers before the recovery has committed.
		got, err := issues.Get(ctx, app.IssueGetRequest_builder{Ref: app.IssueRef_builder{Id: is.GetId()}.Build(), Select: app.IssueSelect_builder{All: &all}.Build()}.Build())
		if err == nil && got.GetState() == "closed" && got.GetCloseReason() == "interrupted.diag_gap" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after the gap: state %s, close reason %s: %v", got.GetState(), got.GetCloseReason(), err)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// The next Issue of the Condition is not shelved, and is still out of
	// service.
	deadline = time.Now().Add(10 * time.Second)
	for {
		appError(t, i)
		rule := "app.error"
		res, err := issues.List(ctx, app.IssueListRequest_builder{Filters: []*app.IssueFilter{app.IssueFilter_builder{Rule: &rule}.Build()}}.Build())
		var next *app.Issue
		for _, v := range res.GetItems() {
			if v.GetState() != "closed" {
				next = v
			}
		}
		if next != nil {
			if next.GetShelved() || !next.GetOutOfService() {
				t.Errorf("the next issue: shelved %v, out of service %v", next.GetShelved(), next.GetOutOfService())
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no issue after the gap: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	cv, err := conds.Get(ctx, app.ConditionGetRequest_builder{Ref: ref}.Build())
	if err != nil {
		t.Fatal(err)
	}
	if cv.GetShelved() || !cv.GetOutOfService() {
		t.Errorf("the condition after the gap: shelved %v, out of service %v", cv.GetShelved(), cv.GetOutOfService())
	}

	// And in the Store: a start inside the window reads back what is there.
	stop(i, conn)
	c.Engine.RecoveryWindow = 10 * time.Second
	i, conn = start()
	conds = app.NewConditionServiceClient(conn)
	deadline = time.Now().Add(10 * time.Second)
	for {
		cv, err := conds.Get(ctx, app.ConditionGetRequest_builder{Ref: ref}.Build())
		if err == nil && cv.GetOutOfService() {
			if cv.GetShelved() {
				t.Error("the one_shot shelve was still stored after the gap")
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the condition after the second restart: %v %v", cv, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
