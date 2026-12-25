/*
Copyright 2026 The Aibrix Team.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package grafana_test

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
)

const (
	token  = "s3cret-token"
	chosen = "team-prometheus" // deliberately not the default data source
)

type saved struct {
	Folder    string
	Dashboard map[string]any
}

type fakeGrafana struct {
	mu         sync.Mutex
	dashboards map[string]saved
	writes     int
	refuse     string // uid whose write is answered with refuseCode
	refuseCode int
	cutShort   bool // the refusal ends before its declared length
}

func (f *fakeGrafana) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	user, pass, _ := r.BasicAuth()
	if r.Header.Get("Authorization") != "Bearer "+token && (user != "admin" || pass != token) {
		http.Error(w, `{"message":"Unauthorized"}`, http.StatusUnauthorized)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case r.URL.Path == "/api/datasources/uid/"+chosen:
		_, _ = w.Write([]byte(`{"uid":"team-prometheus","name":"Team Prometheus","type":"prometheus"}`))
	case r.URL.Path == "/api/datasources/uid/logs":
		_, _ = w.Write([]byte(`{"uid":"logs","name":"Logs","type":"loki"}`))
	case r.URL.Path == "/api/folders/nope":
		// Grafana answers 403, not 404, to a non-admin asking for a missing folder.
		http.Error(w, `{"message":"Permissions needed: folders:read"}`, http.StatusForbidden)
	case r.URL.Path == "/api/folders/aibrix":
		_, _ = w.Write([]byte(`{"uid":"aibrix"}`))
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/dashboards/uid/"):
		d, ok := f.dashboards[strings.TrimPrefix(r.URL.Path, "/api/dashboards/uid/")]
		if !ok {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"dashboard": d.Dashboard})
	case r.Method == http.MethodPost && r.URL.Path == "/api/dashboards/db":
		var body struct {
			Dashboard map[string]any `json:"dashboard"`
			FolderUID string         `json:"folderUid"`
			Overwrite bool           `json:"overwrite"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		uid, _ := body.Dashboard["uid"].(string)
		old, exists := f.dashboards[uid]
		if body.Dashboard["id"] != nil || exists && !body.Overwrite && body.Dashboard["version"] != old.Dashboard["version"] {
			http.Error(w, `{"status":"version-mismatch"}`, http.StatusPreconditionFailed)
			return
		}
		// Grafana 10.4 to 11.4 also matches on title within the folder, and
		// with overwrite set replaces that dashboard, whatever its uid.
		for other, d := range f.dashboards {
			if other == uid || d.Folder != body.FolderUID || d.Dashboard["title"] != body.Dashboard["title"] {
				continue
			}
			if !body.Overwrite {
				http.Error(w, `{"status":"name-exists"}`, http.StatusPreconditionFailed)
				return
			}
			delete(f.dashboards, other)
		}
		if uid == f.refuse {
			// Echo the header, as a debugging proxy would.
			if f.cutShort {
				w.Header().Set("Content-Length", "100")
				w.WriteHeader(f.refuseCode)
				_, _ = w.Write([]byte("cut"))
				return
			}
			http.Error(w, r.Header.Get("Authorization"), f.refuseCode)
			return
		}
		version, _ := old.Dashboard["version"].(float64)
		body.Dashboard["version"] = version + 1
		f.writes++
		f.dashboards[uid] = saved{body.FolderUID, body.Dashboard}
		_, _ = w.Write([]byte(`{"status":"success"}`))
	default:
		http.Error(w, `{"message":"not found"}`, http.StatusNotFound)
	}
}

// dashboardDir copies the command and the shipped dashboards, plus one the
// command has never heard of, so discovery is part of what is tested.
func dashboardDir(t *testing.T) (string, int) {
	t.Helper()
	dir := t.TempDir()
	files, err := filepath.Glob("*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("no dashboards: %v", err)
	}
	for _, name := range append(files, "import_dashboards.py") {
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	extra := `{"uid":"new-one","title":"New","__inputs":[{"name":"DS_PROMETHEUS","type":"datasource","pluginId":"prometheus"}],` +
		`"panels":[{"datasource":{"type":"prometheus","uid":"${DS_PROMETHEUS}"}}]}`
	if err := os.WriteFile(filepath.Join(dir, "New.json"), []byte(extra), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir, len(files) + 1
}

// checkDataSources fails if any Prometheus reference in a dashboard can
// resolve to something other than the chosen data source.
func checkDataSources(t *testing.T, uid string, dashboard map[string]any) {
	t.Helper()
	allowed := map[string]bool{chosen: true}
	templating, _ := dashboard["templating"].(map[string]any)
	variables, _ := templating["list"].([]any)
	for _, item := range variables {
		v := item.(map[string]any)
		if v["type"] != "datasource" {
			continue
		}
		current, _ := v["current"].(map[string]any)
		if current["value"] != chosen {
			t.Errorf("%s: variable %v selects %v", uid, v["name"], current["value"])
		}
		allowed["${"+v["name"].(string)+"}"] = true
	}
	var walk func(any)
	walk = func(node any) {
		switch n := node.(type) {
		case map[string]any:
			if ds, ok := n["datasource"].(map[string]any); ok && ds["type"] == "prometheus" {
				if ref, _ := ds["uid"].(string); !allowed[ref] {
					t.Errorf("%s: data source reference %q", uid, ref)
				}
			}
			for _, child := range n {
				walk(child)
			}
		case []any:
			for _, child := range n {
				walk(child)
			}
		}
	}
	walk(dashboard)
}

// notHTTP returns the URL of a listener that answers with something else.
func notHTTP(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			_, _ = conn.Read(make([]byte, 4096))
			_, _ = conn.Write([]byte("SSH-2.0-nope\r\n"))
			_ = conn.Close()
		}
	}()
	return "http://" + listener.Addr().String()
}

func TestImportDashboards(t *testing.T) {
	ok := []string{"--folder", "aibrix", "--datasource", chosen}
	auth := []string{"GRAFANA_TOKEN=" + token}
	tests := []struct {
		name   string
		args   []string
		env    []string
		runs   int
		want   string // substring of the failure output; empty means success
		file   string // content of one more dashboard file
		refuse string
		code   int // status for the refused write, 403 if unset
		cut    bool
	}{
		{name: "fresh install with a token", args: ok, env: auth, runs: 1},
		{name: "repeat install creates no duplicates", args: ok, env: auth, runs: 2},
		{name: "basic auth", args: ok, env: []string{"GRAFANA_USER=admin", "GRAFANA_PASSWORD=" + token}, runs: 1},
		{name: "data source is not Prometheus", args: []string{"--folder", "aibrix", "--datasource", "logs"}, env: auth, runs: 1, want: "is loki, not prometheus"},
		{name: "data source does not exist", args: []string{"--folder", "aibrix", "--datasource", "nope"}, env: auth, runs: 1, want: "data source 'nope' not found"},
		{name: "folder does not exist", args: []string{"--folder", "nope", "--datasource", chosen}, env: auth, runs: 1, want: "folder 'nope' not found, or no permission to read it (HTTP 403)"},
		{name: "bad credentials", args: ok, env: []string{"GRAFANA_TOKEN=wrong-" + token}, runs: 1, want: "rejected the credentials"},
		{name: "dashboard without a uid", args: ok, env: auth, runs: 1, want: "Z.json: dashboard has no uid", file: `{"title":"Z"}`},
		{name: "empty folder UID", args: []string{"--folder", "", "--datasource", chosen}, env: auth, runs: 1, want: "--folder is not a Grafana UID"},
		{name: "data source UID is a path segment", args: []string{"--folder", "aibrix", "--datasource", ".."}, env: auth, runs: 1, want: "--datasource is not a Grafana UID"},
		{name: "unsupported input", args: ok, env: auth, runs: 1, want: "Z.json: unsupported input DS_LOKI", file: `{"uid":"z","__inputs":[{"name":"DS_LOKI","type":"datasource","pluginId":"loki"}]}`},
		{name: "two files with one uid", args: ok, env: auth, runs: 1, want: "Z.json: same uid as New.json", file: `{"uid":"new-one"}`},
		{name: "refused write names the file and stops", args: ok, env: auth, runs: 1, want: "AIBrix_Control_Plane_Runtime_Dashboard.json: Grafana answered HTTP 403", refuse: "deksjt08bf4lce"},
		{name: "credentials refused during a write", args: ok, env: auth, runs: 1, want: "AIBrix_Control_Plane_Runtime_Dashboard.json: Grafana rejected the credentials", refuse: "deksjt08bf4lce", code: http.StatusUnauthorized},
		{name: "refusal cut short", args: ok, env: auth, runs: 1, want: "AIBrix_Control_Plane_Runtime_Dashboard.json: Grafana answered HTTP 403", refuse: "deksjt08bf4lce", cut: true},
		{name: "token with a space", args: ok, env: []string{"GRAFANA_TOKEN=" + token + " x"}, runs: 1, want: "contains characters"},
		{name: "URL password that cannot be parsed", args: ok, env: []string{"GRAFANA_URL=http://admin:\u2100" + token + "@127.0.0.1:1"}, runs: 1, want: "must not contain credentials"},
		{name: "older data source UID reaches Grafana", args: []string{"--folder", "aibrix", "--datasource", "old prom"}, env: auth, runs: 1, want: "data source 'old prom' not found"},
		{name: "uid that is not a string", args: ok, env: auth, runs: 1, want: "Z.json: dashboard has no uid", file: `{"uid":{"a":1}}`},
		{name: "password with a reserved character in the URL", args: ok, env: []string{"GRAFANA_URL=http://admin:12#" + token + "@127.0.0.1:1"}, runs: 1, want: "must not contain credentials"},
		{name: "URL is not an HTTP server", args: ok, env: append([]string{"GRAFANA_URL=" + notHTTP(t)}, auth...), runs: 1, want: "no usable answer"},
		{name: "malformed token", args: ok, env: []string{"GRAFANA_TOKEN=" + token + "\nx"}, runs: 1, want: "contains characters"},
		{name: "no credentials", args: ok, runs: 1, want: "set GRAFANA_TOKEN"},
		{name: "password in the URL", args: ok, env: []string{"GRAFANA_URL=http://admin:" + token + "@127.0.0.1:1"}, runs: 1, want: "must not contain credentials"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			other := saved{"other", map[string]any{"uid": "unrelated"}}
			fake := &fakeGrafana{dashboards: map[string]saved{"unrelated": other}, refuse: tt.refuse, refuseCode: tt.code, cutShort: tt.cut}
			if fake.refuseCode == 0 {
				fake.refuseCode = http.StatusForbidden
			}
			server := httptest.NewServer(fake)
			defer server.Close()
			dir, count := dashboardDir(t)
			if tt.file != "" {
				if err := os.WriteFile(filepath.Join(dir, "Z.json"), []byte(tt.file), 0o600); err != nil {
					t.Fatal(err)
				}
			}

			for range tt.runs {
				cmd := exec.Command("python3", append([]string{filepath.Join(dir, "import_dashboards.py")}, tt.args...)...)
				cmd.Env = append([]string{"PATH=" + os.Getenv("PATH"), "GRAFANA_URL=" + server.URL}, tt.env...)
				out, err := cmd.CombinedOutput()
				if strings.Contains(string(out), token) {
					t.Fatalf("output shows the credential: %s", out)
				}
				if tt.want == "" && err != nil {
					t.Fatalf("import failed: %v\n%s", err, out)
				}
				if tt.want != "" && (err == nil || !strings.Contains(string(out), tt.want)) {
					t.Fatalf("want failure with %q, got err=%v\n%s", tt.want, err, out)
				}
			}

			if !reflect.DeepEqual(fake.dashboards["unrelated"], saved{"other", map[string]any{"uid": "unrelated"}}) {
				t.Errorf("unrelated dashboard changed: %v", fake.dashboards["unrelated"])
			}
			if tt.want != "" {
				if fake.writes != 0 {
					t.Errorf("failed run wrote %d dashboards", fake.writes)
				}
				return
			}
			if got := len(fake.dashboards) - 1; got != count {
				t.Errorf("installed %d dashboards, want %d", got, count)
			}
			for uid, d := range fake.dashboards {
				if uid == "unrelated" {
					continue
				}
				if d.Folder != "aibrix" {
					t.Errorf("%s: folder %q", uid, d.Folder)
				}
				checkDataSources(t, uid, d.Dashboard)
			}
		})
	}
}

func TestImportDashboardsKeepsSameTitleDashboard(t *testing.T) {
	theirs := saved{"aibrix", map[string]any{"uid": "theirs", "title": "AIBrix Control Plane Runtime Metrics"}}
	fake := &fakeGrafana{dashboards: map[string]saved{"theirs": theirs}}
	server := httptest.NewServer(fake)
	defer server.Close()
	dir, _ := dashboardDir(t)

	cmd := exec.Command("python3", filepath.Join(dir, "import_dashboards.py"), "--folder", "aibrix", "--datasource", chosen)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "GRAFANA_URL=" + server.URL, "GRAFANA_TOKEN=" + token}
	out, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(out), "name-exists") {
		t.Fatalf("want a same-title error, got err=%v\n%s", err, out)
	}
	if !reflect.DeepEqual(fake.dashboards["theirs"], theirs) {
		t.Errorf("their dashboard changed: %v", fake.dashboards["theirs"])
	}
}

func TestImportDashboardsDoesNotFollowRedirects(t *testing.T) {
	var leaked []string
	elsewhere := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		leaked = append(leaked, r.Header.Get("Authorization"))
	}))
	defer elsewhere.Close()
	server := httptest.NewServer(http.RedirectHandler(elsewhere.URL, http.StatusFound))
	defer server.Close()
	dir, _ := dashboardDir(t)

	cmd := exec.Command("python3", filepath.Join(dir, "import_dashboards.py"), "--folder", "aibrix", "--datasource", chosen)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "GRAFANA_URL=" + server.URL, "GRAFANA_TOKEN=" + token}
	out, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(out), "HTTP 302") {
		t.Fatalf("want a redirect error, got err=%v\n%s", err, out)
	}
	if len(leaked) != 0 {
		t.Errorf("redirect was followed: %q", leaked)
	}
}
