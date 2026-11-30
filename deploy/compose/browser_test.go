//go:build e2e

package compose_test

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

// A browser reaches the same API on WARD_HTTP (localhost:14320) in either form
// of the environment. With Ward inside a Collector the dashboard's page is
// there too, which WARD_DASHBOARD=1 checks:
//
//	cd deploy/compose
//	docker compose -f docker-compose.yaml -f docker-compose.collector.yaml up -d --build
//	WARD_DASHBOARD=1 go test -tags e2e -count=1 -v -run TestBrowser ./deploy/compose/
func TestBrowser(t *testing.T) {
	base := "http://" + env("WARD_HTTP", "localhost:14320")

	// What the dashboard reads: the component tree, and the rules with what
	// each is held to.
	components := connect(t, base, "ward.ComponentService/List")
	if !strings.Contains(components, `"fleet"`) {
		t.Errorf("the component tree has no fleet:\n%s", components)
	}
	rules := connect(t, base, "ward.RuleService/List")
	if !strings.Contains(rules, `"criteria"`) || !strings.Contains(rules, `"normalMin"`) {
		t.Errorf("the rules carry no criteria with a normal range:\n%.2000s", rules)
	}

	if env("WARD_DASHBOARD", "") == "" {
		return
	}
	res, err := http.Get(base + "/")
	if err != nil {
		t.Fatalf("the page: %v", err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != http.StatusOK || !strings.Contains(string(body), `<div id="root"></div>`) {
		t.Fatalf("the page: %d\n%s", res.StatusCode, body)
	}
}

// connect makes a Connect call as a page does, with JSON, and answers the body.
func connect(t *testing.T, base, method string) string {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, base+"/"+method, strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Connect-Protocol-Version", "1")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s: %v", method, err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("%s: %d %s", method, res.StatusCode, body)
	}
	return string(body)
}
