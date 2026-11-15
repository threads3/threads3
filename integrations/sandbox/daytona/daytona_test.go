package daytona

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/threads3/framework/integrations/sandbox/remotebox"
	"github.com/threads3/framework/integrations/sandbox/remotebox/remoteboxtest"
)

// fakeDaytona serves the Daytona API and one toolbox per sandbox over
// temp directories.
func fakeDaytona(t *testing.T) (*httptest.Server, *[]map[string]any) {
	var mu sync.Mutex
	roots := map[string]string{}
	polls := map[string]int{}
	var created []map[string]any
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer key" {
			w.WriteHeader(401)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
		switch {
		case r.Method == "POST" && r.URL.Path == "/api/sandbox":
			var body map[string]any
			json.NewDecoder(r.Body).Decode(&body)
			created = append(created, body)
			id := "sb" + string(rune('0'+len(created)))
			roots[id] = t.TempDir()
			json.NewEncoder(w).Encode(map[string]any{"id": id, "state": "creating", "toolboxProxyUrl": srv.URL + "/toolbox"})
		case len(parts) == 3 && parts[1] == "sandbox":
			if _, ok := roots[parts[2]]; !ok {
				w.WriteHeader(404)
				w.Write([]byte(`{"message":"sandbox not found"}`))
				return
			}
			if r.Method == "DELETE" {
				delete(roots, parts[2])
				return
			}
			polls[parts[2]]++
			state := "started"
			if polls[parts[2]] == 1 {
				state = "starting"
			}
			json.NewEncoder(w).Encode(map[string]any{"id": parts[2], "state": state, "toolboxProxyUrl": srv.URL + "/toolbox"})
		case parts[0] == "toolbox":
			root, ok := roots[parts[1]]
			if !ok {
				w.WriteHeader(404)
				return
			}
			switch strings.Join(parts[2:], "/") {
			case "process/execute":
				var body struct {
					Command string `json:"command"`
					Cwd     string `json:"cwd"`
					Timeout int    `json:"timeout"`
				}
				json.NewDecoder(r.Body).Decode(&body)
				mu.Unlock()
				out, code, timedOut := remoteboxtest.Shell(root, body.Command, body.Cwd, time.Duration(body.Timeout)*time.Second)
				mu.Lock()
				if timedOut {
					w.WriteHeader(408)
					return
				}
				json.NewEncoder(w).Encode(map[string]any{"exitCode": code, "result": out})
			case "files/download":
				data, err := os.ReadFile(root + r.URL.Query().Get("path"))
				if err != nil {
					w.WriteHeader(404)
					w.Write([]byte(`{"message":"file not found"}`))
					return
				}
				w.Write(data)
			case "files/upload-v2":
				f, _, err := r.FormFile("file")
				if err != nil {
					w.WriteHeader(400)
					return
				}
				data, _ := io.ReadAll(f)
				p := root + r.URL.Query().Get("path")
				if os.WriteFile(p, data, 0o644) != nil {
					w.WriteHeader(400)
					return
				}
			default:
				w.WriteHeader(404)
			}
		default:
			w.WriteHeader(404)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &created
}

func TestContractOnFakeAPI(t *testing.T) {
	srv, created := fakeDaytona(t)
	d := New(Config{APIKey: "key", APIURL: srv.URL + "/api", Snapshot: "snap-1"})
	remoteboxtest.Run(t, d, "/home/user/workspace")
	c := (*created)[0]
	if c["networkBlockAll"] != true || c["snapshot"] != "snap-1" || c["autoStopInterval"] != float64(10) || c["autoDeleteInterval"] != float64(0) {
		t.Fatalf("create body: %v", c)
	}
	if _, err := New(Config{APIKey: "wrong", APIURL: srv.URL + "/api"}).Create(t.Context(), remotebox.CreateOptions{}); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("bad key: %v", err)
	}
}
