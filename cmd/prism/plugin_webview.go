package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	bridgeconfig "rokid-prism-hub/internal/config"
)

// The selected webview runtime owns a native app packaged at the plugin root.
// WebView.app is the explicit entry point for packages with multiple apps.
func dashboardPluginWebViewPath(root, mode, goos string) (string, bool) {
	if mode != "webview" || goos != "darwin" || root == "" {
		return "", false
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return "", false
	}
	// Installed plugins can expose their active package through a current symlink.
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return "", false
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		return "", false
	}

	var candidate string
	count := 0
	for _, entry := range entries {
		if !strings.EqualFold(filepath.Ext(entry.Name()), ".app") {
			continue
		}
		candidate = entry.Name()
		count++
		if candidate == "WebView.app" {
			break
		}
	}
	if count != 1 && candidate != "WebView.app" {
		return "", false
	}
	app := filepath.Join(root, candidate)
	contents := filepath.Join(app, "Contents")
	executableDir := filepath.Join(contents, "MacOS")
	// Do not follow links from the bundle to apps or executables outside the package.
	for _, dir := range []string{app, contents, executableDir} {
		info, err := os.Lstat(dir)
		if err != nil || !info.IsDir() {
			return "", false
		}
	}
	plist := filepath.Join(contents, "Info.plist")
	info, err := os.Lstat(plist)
	if err != nil || !info.Mode().IsRegular() {
		return "", false
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	data, err := exec.CommandContext(ctx, "/usr/bin/plutil", "-extract", "CFBundleExecutable", "raw", "-o", "-", plist).Output()
	executable := strings.TrimRight(string(data), "\r\n")
	if err != nil || executable == "" || strings.ContainsAny(executable, "/\\\x00\r\n") {
		return "", false
	}
	info, err = os.Lstat(filepath.Join(executableDir, executable))
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 {
		return "", false
	}
	return app, true
}

func openDashboardPluginWebView(ctx context.Context, appPath string) error {
	return exec.CommandContext(ctx, "/usr/bin/open", "-a", appPath).Run()
}

func dashboardPluginWebViewHandler(configPath string, openApp func(context.Context, string) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeDashboardError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		contentType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || contentType != "application/json" {
			writeDashboardError(w, http.StatusUnsupportedMediaType, "expected application/json")
			return
		}
		var req struct {
			PluginID string `json:"plugin_id"`
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&req); err != nil || decoder.Decode(new(any)) != io.EOF {
			writeDashboardError(w, http.StatusBadRequest, "invalid JSON body")
			return
		}
		pluginID := strings.ToLower(strings.TrimSpace(req.PluginID))
		if pluginID == "" {
			writeDashboardError(w, http.StatusBadRequest, "plugin_id required")
			return
		}
		cfg, err := bridgeconfig.Load(configPath)
		if err != nil {
			writeDashboardError(w, http.StatusServiceUnavailable, "Hub configuration is unavailable")
			return
		}
		plugin, err := dashboardPluginManifest(cfg, pluginID)
		if err != nil {
			writeDashboardError(w, http.StatusNotFound, err.Error())
			return
		}
		mode := plugin.Manifest.RuntimeMode(cfg.Bridge.Plugins[plugin.Manifest.ID].Mode)
		appPath, ok := dashboardPluginWebViewPath(plugin.Root, mode, runtimeGOOS())
		if !ok {
			writeDashboardError(w, http.StatusBadRequest, "plugin WebView is unavailable in the current runtime mode or platform")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		if err := openApp(ctx, appPath); err != nil {
			writeDashboardError(w, http.StatusServiceUnavailable, fmt.Sprintf("open plugin WebView: %v", err))
			return
		}
		writeDashboardJSON(w, http.StatusOK, map[string]any{"ok": true})
	}
}
