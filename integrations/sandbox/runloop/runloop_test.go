package runloop

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/threads3/framework/integrations/sandbox/remotebox"
	"github.com/threads3/framework/integrations/sandbox/remotebox/remoteboxtest"
)

var timeoutRe = regexp.MustCompile(`timeout -s KILL (\d+) `)
var cdRe = regexp.MustCompile(`^cd '([^']*)' && `)

// fakeRunloop serves the devbox API over temp directories.
func fakeRunloop(t *testing.T) (*httptest.Server, *[]map[string]any) {
	var mu sync.Mutex
	roots := map[string]string{}
	var created []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer key" {
			w.WriteHeader(401)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/") // v1 devboxes id op
		if r.Method == "POST" && r.URL.Path == "/v1/devboxes" {
			var body map[string]any
			json.NewDecoder(r.Body).Decode(&body)
			created = append(created, body)
			id := "dbx_" + strconv.Itoa(len(created))
			roots[id] = t.TempDir()
			json.NewEncoder(w).Encode(map[string]any{"id": id, "status": "provisioning"})
			return
		}
		if len(parts) < 3 {
			w.WriteHeader(404)
			return
		}
		root, ok := roots[parts[2]]
		if !ok {
			w.WriteHeader(404)
			w.Write([]byte(`{"message":"devbox not found"}`))
			return
		}
		op := ""
		if len(parts) == 4 {
			op = parts[3]
		}
		switch op {
		case "":
			json.NewEncoder(w).Encode(map[string]any{"id": parts[2], "status": "running"})
		case "execute_sync":
			var body struct {
				Command string `json:"command"`
			}
			json.NewDecoder(r.Body).Decode(&body)
			cmd, timeout := body.Command, time.Duration(0)
			cwd := "/"
			if m := cdRe.FindStringSubmatch(cmd); m != nil {
				cwd, cmd = m[1], cmd[len(m[0]):]
			}
			if m := timeoutRe.FindStringSubmatch(cmd); m != nil {
				n, _ := strconv.Atoi(m[1])
				timeout, cmd = time.Duration(n)*time.Second, strings.Replace(cmd, m[0], "", 1)
			}
			mu.Unlock()
			out, code, _ := remoteboxtest.Shell(root, cmd, cwd, timeout)
			mu.Lock()
			json.NewEncoder(w).Encode(map[string]any{"exit_status": code, "stdout": out, "stderr": ""})
		case "download_file":
			var body struct {
				Path string `json:"path"`
			}
			json.NewDecoder(r.Body).Decode(&body)
			data, err := os.ReadFile(root + body.Path)
			if err != nil {
				w.WriteHeader(404)
				return
			}
			w.Write(data)
		case "upload_file":
			f, _, err := r.FormFile("file")
			if err != nil {
				w.WriteHeader(400)
				return
			}
			data, _ := io.ReadAll(f)
			if os.WriteFile(root+r.FormValue("path"), data, 0o644) != nil {
				w.WriteHeader(400)
			}
		case "keep_alive":
		case "shutdown":
			delete(roots, parts[2])
		default:
			w.WriteHeader(404)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &created
}

func TestContractOnFakeAPI(t *testing.T) {
	srv, created := fakeRunloop(t)
	d := New(Config{APIKey: "key", BaseURL: srv.URL, Blueprint: "bp", OfflinePolicy: "np_offline"})
	remoteboxtest.Run(t, d, "/home/user/workspace")
	launch := (*created)[0]["launch_parameters"].(map[string]any)
	if (*created)[0]["blueprint_name"] != "bp" || launch["network_policy_id"] != "np_offline" || launch["keep_alive_time_seconds"] != float64(600) {
		t.Fatalf("create body: %v", (*created)[0])
	}
	if _, err := d.Create(t.Context(), remotebox.CreateOptions{Internet: true}); err != nil {
		t.Fatal(err)
	}
	if l := (*created)[1]["launch_parameters"].(map[string]any); l["network_policy_id"] != nil {
		t.Fatalf("internet devbox got the offline policy: %v", l)
	}
}
