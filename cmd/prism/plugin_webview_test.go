package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	bridgeconfig "rokid-prism-hub/internal/config"
)

func writeWebViewTestBundle(t *testing.T, root, bundleName, executable string) string {
	t.Helper()
	app := filepath.Join(root, bundleName)
	bin := filepath.Join(app, "Contents", "MacOS")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	plist := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict><key>CFBundleExecutable</key><string>%s</string></dict></plist>`, executable)
	if err := os.WriteFile(filepath.Join(app, "Contents", "Info.plist"), []byte(plist), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, executable), nil, 0o755); err != nil {
		t.Fatal(err)
	}
	resolved, err := filepath.EvalSymlinks(app)
	if err != nil {
		t.Fatal(err)
	}
	return resolved
}

func TestDashboardPluginWebViewResolvesPackagedApp(t *testing.T) {
	if runtimeGOOS() != "darwin" {
		t.Skip("macOS bundle discovery uses plutil")
	}
	root := t.TempDir()
	app := writeWebViewTestBundle(t, root, "Sample Login.app", "Independent Window")
	current := filepath.Join(t.TempDir(), "current")
	if err := os.Symlink(root, current); err != nil {
		t.Fatal(err)
	}
	if path, ok := dashboardPluginWebViewPath(current, "webview", "darwin"); !ok || path != app {
		t.Fatalf("single bundle resolved to %q, want %q", path, app)
	}
	for _, tc := range [][2]string{{"desktop", "darwin"}, {"webview", "windows"}} {
		if path, ok := dashboardPluginWebViewPath(current, tc[0], tc[1]); ok {
			t.Fatalf("%v unexpectedly exposed %q", tc, path)
		}
	}
	writeWebViewTestBundle(t, root, "Helper.app", "Helper")
	if path, ok := dashboardPluginWebViewPath(current, "webview", "darwin"); ok {
		t.Fatalf("ambiguous package exposed %q", path)
	}
	entry := writeWebViewTestBundle(t, root, "WebView.app", "Login")
	if path, ok := dashboardPluginWebViewPath(current, "webview", "darwin"); !ok || path != entry {
		t.Fatalf("explicit entry point resolved to %q, want %q", path, entry)
	}
	bin := filepath.Join(entry, "Contents", "MacOS")
	if err := os.WriteFile(filepath.Join(bin, "Sibling"), nil, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(bin, "Login")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/usr/bin/true", filepath.Join(bin, "Login")); err != nil {
		t.Fatal(err)
	}
	if path, ok := dashboardPluginWebViewPath(current, "webview", "darwin"); ok {
		t.Fatalf("bundle with a symlinked main executable exposed %q", path)
	}
}

func TestDashboardPluginWebViewUsesRequestedPluginAndMode(t *testing.T) {
	root := t.TempDir()
	cfg := bridgeconfig.Default()
	cfg.Bridge.PluginDirs = []string{root}
	cfg.Bridge.Plugins["desktop-only"] = bridgeconfig.PluginConfig{Mode: "desktop"}
	configPath := filepath.Join(t.TempDir(), "config.yaml")
	if err := cfg.Save(configPath); err != nil {
		t.Fatal(err)
	}

	var wantedApp string
	for _, id := range []string{"sample-agent", "desktop-only"} {
		installed := filepath.Join(root, id)
		dir := filepath.Join(installed, "versions", "1.2.3")
		app := writeWebViewTestBundle(t, dir, "Login.app", id)
		if err := os.WriteFile(filepath.Join(installed, "state.json"), []byte(`{"active_version":"1.2.3"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if id == "sample-agent" {
			wantedApp = app
		}
		manifest := fmt.Sprintf(`id: %s
display_name: Sample Agent
version: 1.2.3
integration_mode: desktop-automation
transport: process
command: ["./adapter"]
runtime_modes: [webview, desktop]
`, id)
		if err := os.WriteFile(filepath.Join(dir, "pluginbridge-plugin.yaml"), []byte(manifest), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	supported := runtimeGOOS() == "darwin"
	items := dashboardPlugins([]string{root}, cfg)
	if len(items) != 2 {
		t.Fatalf("expected two installed plugins, got %d", len(items))
	}
	for _, item := range items {
		want := item["plugin_id"] == "sample-agent" && supported
		if got := item["can_open_webview"]; got != want {
			t.Fatalf("%s can_open_webview = %v, want %v", item["plugin_id"], got, want)
		}
	}
	var opened []string
	handler := dashboardPluginWebViewHandler(configPath, func(_ context.Context, app string) error {
		opened = append(opened, app)
		return nil
	})
	successStatus := http.StatusOK
	if !supported {
		successStatus = http.StatusBadRequest
	}
	for _, tc := range []struct {
		method, media, body string
		status              int
	}{
		{http.MethodGet, "application/json", "", http.StatusMethodNotAllowed},
		{http.MethodPost, "text/plain", `{"plugin_id":"sample-agent"}`, http.StatusUnsupportedMediaType},
		{http.MethodPost, "application/json", `{"plugin_id":"sample-agent","app_path":"/Applications/Other.app"}`, http.StatusBadRequest},
		{http.MethodPost, "application/json", `{"plugin_id":"sample-agent"} {}`, http.StatusBadRequest},
		{http.MethodPost, "application/json", `{"plugin_id":"missing"}`, http.StatusNotFound},
		{http.MethodPost, "application/json", `{"plugin_id":"desktop-only"}`, http.StatusBadRequest},
		{http.MethodPost, "application/json; charset=utf-8", `{"plugin_id":"sample-agent"}`, successStatus},
	} {
		req := httptest.NewRequest(tc.method, "/api/plugins/webview", strings.NewReader(tc.body))
		req.Header.Set("Content-Type", tc.media)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Fatalf("%s %s = %d, want %d: %s", tc.method, tc.body, w.Code, tc.status, w.Body.String())
		}
	}
	if (supported && (len(opened) != 1 || opened[0] != wantedApp)) || (!supported && len(opened) != 0) {
		t.Fatalf("unexpected launched apps: %q", opened)
	}
}
