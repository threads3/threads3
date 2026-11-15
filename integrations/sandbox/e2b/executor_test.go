package e2b

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/threads3/framework/tool"
)

// fakeE2B serves the platform API and envd for tests: commands are
// answered by a scripted handler, files live in a map per sandbox.
type fakeE2B struct {
	mu      sync.Mutex
	n       int
	alive   map[string]bool
	files   map[string]map[string][]byte
	created []map[string]any
	killed  []string
	ttls    []int
	run     func(sb, cmd string) (out string, code int)
	tokens  map[string]string
}

func newFake(t *testing.T) (*fakeE2B, *Client) {
	f := &fakeE2B{alive: map[string]bool{}, files: map[string]map[string][]byte{}, tokens: map[string]string{}}
	f.run = func(string, string) (string, int) { return "", 0 }
	srv := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(srv.Close)
	return f, &Client{APIKey: "key", APIURL: srv.URL, SandboxURL: srv.URL}
}

func frame(flags byte, v any) []byte {
	b, _ := json.Marshal(v)
	h := make([]byte, 5)
	h[0] = flags
	binary.BigEndian.PutUint32(h[1:], uint32(len(b)))
	return append(h, b...)
}

func (f *fakeE2B) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case r.Method == "POST" && r.URL.Path == "/v2/sandboxes":
		if r.Header.Get("X-API-Key") != "key" {
			w.WriteHeader(401)
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.created = append(f.created, body)
		f.n++
		id := "sb" + string(rune('0'+f.n))
		f.alive[id] = true
		f.files[id] = map[string][]byte{}
		f.tokens[id] = "tok-" + id
		w.WriteHeader(201)
		_ = json.NewEncoder(w).Encode(map[string]any{"sandboxID": id, "envdAccessToken": "tok-" + id, "templateID": "t", "clientID": "c", "envdVersion": "0.1"})
	case r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/timeout"):
		var body struct{ Timeout int }
		_ = json.NewDecoder(r.Body).Decode(&body)
		f.ttls = append(f.ttls, body.Timeout)
	case r.Method == "DELETE" && strings.HasPrefix(r.URL.Path, "/sandboxes/"):
		id := strings.TrimPrefix(r.URL.Path, "/sandboxes/")
		f.killed = append(f.killed, id)
		delete(f.alive, id)
		w.WriteHeader(204)
	default:
		id := r.Header.Get("E2b-Sandbox-Id")
		if !f.alive[id] {
			w.WriteHeader(502)
			_, _ = w.Write([]byte(`{"sandboxId":"` + id + `","message":"The sandbox was not found","code":502}`))
			return
		}
		if r.Header.Get("X-Access-Token") != f.tokens[id] {
			w.WriteHeader(401)
			return
		}
		switch r.URL.Path {
		case "/files":
			p := r.URL.Query().Get("path")
			if r.Method == "GET" {
				b, ok := f.files[id][p]
				if !ok {
					w.WriteHeader(404)
					_, _ = w.Write([]byte(`{"code":404,"message":"path not found"}`))
					return
				}
				_, _ = w.Write(b)
				return
			}
			_ = r.ParseMultipartForm(1 << 20)
			fh, _, _ := r.FormFile("file")
			b, _ := io.ReadAll(fh)
			f.files[id][p] = b
			_, _ = w.Write([]byte(`[]`))
		case "/process.Process/Start":
			raw, _ := io.ReadAll(r.Body)
			var msg struct {
				Process struct {
					Args []string `json:"args"`
				} `json:"process"`
			}
			_ = json.Unmarshal(raw[5:], &msg)
			cmd := msg.Process.Args[len(msg.Process.Args)-1]
			out, code := f.run(id, cmd)
			w.Header().Set("Content-Type", "application/connect+json")
			_, _ = w.Write(frame(0, map[string]any{"event": map[string]any{"start": map[string]any{"pid": 1}}}))
			if out != "" {
				_, _ = w.Write(frame(0, map[string]any{"event": map[string]any{"data": map[string]any{"stdout": base64.StdEncoding.EncodeToString([]byte(out))}}}))
			}
			_, _ = w.Write(frame(0, map[string]any{"event": map[string]any{"end": map[string]any{"exitCode": code, "exited": true}}}))
			_, _ = w.Write(frame(2, map[string]any{}))
		}
	}
}

func exec(t *testing.T, x *Executor, task, name, input string) tool.Result {
	t.Helper()
	r, err := x.Execute(context.Background(), "scope", Environment, tool.Spec{Name: name}, tool.Call{TaskID: task, CallID: "c", Input: json.RawMessage(input)})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestExecutorToolsAndPerTaskSandboxes(t *testing.T) {
	f, cl := newFake(t)
	f.run = func(sb, cmd string) (string, int) {
		switch {
		case strings.HasPrefix(cmd, "mkdir"):
			return "", 0
		case cmd == "echo hi; exit 3":
			return "hi\n", 3
		case strings.HasPrefix(cmd, "find '/home/user/workspace' -mindepth 1"):
			return "f\t12\ta.txt\nd\t4096\tsrc\n", 0
		case strings.HasPrefix(cmd, "find '/home/user/workspace' -name .git"):
			return "a.txt\nsrc/b.go\nsrc/c.md\n", 0
		case strings.Contains(cmd, "grep -rnIP"):
			if !strings.Contains(cmd, "--include='*.go'") || !strings.Contains(cmd, "-e 'func'") {
				return "", 2
			}
			return "./src/b.go:1:func B() {}\n", 0
		}
		return "unexpected: " + cmd, 1
	}
	x := New(Config{Client: cl})
	defer x.Close()
	if r := exec(t, x, "t1", "bash", `{"command":"echo hi; exit 3"}`); r.IsError || r.Content[0].Text != "hi\n\n[exit code: 3]" {
		t.Fatalf("bash %+v", r)
	}
	if r := exec(t, x, "t1", "bash", `{"command":"x","run_in_background":true}`); !r.IsError {
		t.Fatal("background must be refused")
	}
	exec(t, x, "t1", "write_file", `{"path":"a.txt","content":"one\ntwo"}`)
	if r := exec(t, x, "t1", "read_file", `{"path":"a.txt"}`); r.Content[0].Text != "     1\tone\n     2\ttwo\n" {
		t.Fatalf("read %q", r.Content[0].Text)
	}
	if r := exec(t, x, "t1", "edit_file", `{"path":"a.txt","old_string":"two","new_string":"2"}`); r.IsError || string(f.files["sb1"]["/home/user/workspace/a.txt"]) != "one\n2" {
		t.Fatalf("edit %+v", r)
	}
	if r := exec(t, x, "t1", "edit_file", `{"path":"a.txt","old_string":"zzz","new_string":"2"}`); !r.IsError || !strings.Contains(r.Content[0].Text, "not found") {
		t.Fatalf("edit miss %+v", r)
	}
	if r := exec(t, x, "t1", "read_file", `{"path":"nope.txt"}`); !r.IsError || !strings.Contains(r.Content[0].Text, "no such file") {
		t.Fatalf("missing %+v", r)
	}
	if r := exec(t, x, "t1", "list_dir", `{"path":"."}`); r.Content[0].Text != "src/\na.txt\t12\n" {
		t.Fatalf("list %q", r.Content[0].Text)
	}
	if r := exec(t, x, "t1", "glob", `{"pattern":"**/*.go"}`); r.Content[0].Text != "src/b.go\n" {
		t.Fatalf("glob %q", r.Content[0].Text)
	}
	if r := exec(t, x, "t1", "grep", `{"pattern":"func","glob":"*.go"}`); r.Content[0].Text != "src/b.go:1:func B() {}\n" {
		t.Fatalf("grep %q", r.Content[0].Text)
	}
	// one sandbox per task; the request asked for no internet
	exec(t, x, "t2", "read_file", `{"path":"a.txt"}`)
	if len(f.created) != 2 || x.Live() != 2 || f.created[0]["allow_internet_access"] != false || f.created[0]["timeout"] != float64(720) {
		t.Fatalf("created %v live %d", f.created, x.Live())
	}
	if _, ok := f.files["sb2"]["/home/user/workspace/a.txt"]; ok {
		t.Fatal("tasks must not share files")
	}
}

func TestExecutorLimitsRecreatesAndReaps(t *testing.T) {
	f, cl := newFake(t)
	x := New(Config{Client: cl, Max: 1, Idle: time.Minute})
	defer x.Close()
	exec(t, x, "t1", "write_file", `{"path":"a","content":"x"}`)
	if r := exec(t, x, "t2", "write_file", `{"path":"a","content":"x"}`); !r.IsError || !strings.Contains(r.Content[0].Text, "all 1 E2B sandboxes are in use") {
		t.Fatalf("limit %+v", r)
	}
	// the sandbox expires underneath: the next call starts a fresh one and says so
	f.mu.Lock()
	delete(f.alive, "sb1")
	f.mu.Unlock()
	if r := exec(t, x, "t1", "write_file", `{"path":"a","content":"y"}`); r.IsError || !strings.Contains(r.Content[0].Text, "recreated") {
		t.Fatalf("recreate %+v", r)
	}
	if len(f.created) != 2 {
		t.Fatalf("created %d", len(f.created))
	}
	x.ReapIdle(time.Now().Add(2 * time.Minute))
	if x.Live() != 0 || len(f.killed) != 1 || f.killed[0] != "sb2" {
		t.Fatalf("reap live=%d killed=%v", x.Live(), f.killed)
	}
	// todo_write never needs a sandbox
	if r := exec(t, x, "t9", "todo_write", `{"todos":[{"content":"a","status":"pending"}]}`); r.IsError || len(f.created) != 2 {
		t.Fatalf("todo %+v", r)
	}
}

func TestCloseKillsEverySandbox(t *testing.T) {
	f, cl := newFake(t)
	x := New(Config{Client: cl})
	exec(t, x, "a", "write_file", `{"path":"a","content":"x"}`)
	exec(t, x, "b", "write_file", `{"path":"a","content":"x"}`)
	x.Close()
	if len(f.killed) != 2 {
		t.Fatalf("killed %v", f.killed)
	}
	if r := exec(t, x, "c", "write_file", `{"path":"a","content":"x"}`); !r.IsError {
		t.Fatal("closed executor must refuse")
	}
}
