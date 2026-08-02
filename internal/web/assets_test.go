package web_test

// Regression tests for the dashboard's static assets.
//
// The dashboard once loaded its charting library from
// https://unpkg.com/uplot@1.6.31/dist/uPlot.min.js, a URL that does not exist in
// that package and returned 404. The global `uPlot` was therefore never defined,
// every render threw, and the graph stayed blank even though the API was
// returning data correctly. Nothing in the test suite noticed, because no test
// asserted that the assets the page depends on are actually served.

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"smokeping-go/internal/config"
	"smokeping-go/internal/storage"
	"smokeping-go/internal/web"
)

func newTestServer(t *testing.T) *web.Server {
	t.Helper()

	store, err := storage.NewStore(filepath.Join(t.TempDir(), "assets_test.db"))
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	cfg := &config.Config{
		Targets: []config.Target{{ID: "t1", Name: "Target 1", Address: "127.0.0.1"}},
	}

	srv, err := web.NewServer(store, cfg)
	if err != nil {
		t.Fatalf("failed to create web server: %v", err)
	}
	return srv
}

func get(t *testing.T, srv *web.Server, path string) *httptest.ResponseRecorder {
	t.Helper()

	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

// TestVendoredAssetsAreServed asserts every local asset the dashboard requests
// is embedded in the binary and served successfully.
func TestVendoredAssetsAreServed(t *testing.T) {
	srv := newTestServer(t)

	assets := []struct {
		path    string
		minSize int
		substr  string
	}{
		// The IIFE build is required: it is the variant that defines a global
		// `uPlot`, which the dashboard relies on. The ESM and CJS builds do not.
		{path: "/lib/uPlot.iife.min.js", minSize: 10000, substr: "var uPlot"},
		{path: "/lib/uPlot.min.css", minSize: 500, substr: ".uplot"},
	}

	for _, a := range assets {
		rec := get(t, srv, a.path)

		if rec.Code != http.StatusOK {
			t.Errorf("%s: expected 200 OK, got %d (is the file present under internal/web/static/lib and matched by the go:embed pattern?)",
				a.path, rec.Code)
			continue
		}
		if rec.Body.Len() < a.minSize {
			t.Errorf("%s: expected at least %d bytes, got %d", a.path, a.minSize, rec.Body.Len())
		}
		if !strings.Contains(rec.Body.String(), a.substr) {
			t.Errorf("%s: expected the body to contain %q", a.path, a.substr)
		}
	}
}

// TestDashboardAssetReferencesResolve parses the asset URLs out of index.html and
// asserts each one is actually served. This is the check that would have caught
// the 404: the page referenced a filename that did not exist.
func TestDashboardAssetReferencesResolve(t *testing.T) {
	srv := newTestServer(t)

	rec := get(t, srv, "/")
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK for /, got %d", rec.Code)
	}
	html := rec.Body.String()

	// Collect src="..." and href="..." values that are not absolute URLs,
	// anchors or protocol-relative.
	re := regexp.MustCompile(`(?:src|href)="([^"]+)"`)
	matches := re.FindAllStringSubmatch(html, -1)
	if len(matches) == 0 {
		t.Fatal("expected index.html to reference at least one asset")
	}

	checked := 0
	for _, m := range matches {
		ref := m[1]
		if ref == "" || strings.HasPrefix(ref, "#") ||
			strings.HasPrefix(ref, "http://") || strings.HasPrefix(ref, "https://") ||
			strings.HasPrefix(ref, "//") || strings.HasPrefix(ref, "data:") {
			continue
		}

		path := ref
		if !strings.HasPrefix(path, "/") {
			path = "/" + path
		}

		if got := get(t, srv, path); got.Code != http.StatusOK {
			t.Errorf("index.html references %q but %s returns HTTP %d", ref, path, got.Code)
		}
		checked++
	}

	if checked == 0 {
		t.Error("expected at least one local asset reference in index.html; are the assets still loaded from a CDN?")
	}
}

// TestDashboardHasNoExternalAssetDependencies keeps the dashboard self-contained.
// A network monitor has to keep working when the network it monitors is down, and
// an unreachable CDN previously left the page unable to draw anything.
func TestDashboardHasNoExternalAssetDependencies(t *testing.T) {
	srv := newTestServer(t)

	rec := get(t, srv, "/")
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK for /, got %d", rec.Code)
	}

	// Scoped to the tags that actually load assets, so an ordinary external link
	// such as a documentation anchor in the footer is not mistaken for a render
	// blocking dependency.
	re := regexp.MustCompile(`<(?:script|link)\b[^>]*\b(?:src|href)="(https?:)?//[^"]+"`)
	if found := re.FindAllString(rec.Body.String(), -1); len(found) > 0 {
		t.Errorf("index.html loads external assets, which breaks the dashboard when the network is unavailable: %v", found)
	}
}
