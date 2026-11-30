package dashboard_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/lesomnus/ward/dashboard"
)

// The page and what it loads are there, and the page loads them by relative
// paths, so it does not care where it is mounted.
func TestHandlerServesThePage(t *testing.T) {
	s := httptest.NewServer(dashboard.Handler())
	defer s.Close()

	page := get(t, s.URL+"/", "text/html")
	if !strings.Contains(page, `<div id="root"></div>`) {
		t.Fatalf("not the page:\n%s", page)
	}

	assets := regexp.MustCompile(`(?:src|href)="(\./assets/[^"]+)"`).FindAllStringSubmatch(page, -1)
	if len(assets) == 0 {
		t.Fatalf("the page loads nothing by a relative path:\n%s", page)
	}
	for _, a := range assets {
		get(t, s.URL+"/"+strings.TrimPrefix(a[1], "./"), "")
	}
}

func get(t *testing.T, url string, contentType string) string {
	t.Helper()
	res, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	if res.StatusCode != http.StatusOK {
		t.Fatalf("%s: %d", url, res.StatusCode)
	}
	if contentType != "" && !strings.HasPrefix(res.Header.Get("Content-Type"), contentType) {
		t.Fatalf("%s: %s", url, res.Header.Get("Content-Type"))
	}
	return string(b)
}
