package a2a_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/threads3/framework/a2a"
	"github.com/threads3/framework/integrations/model/fake"
	"github.com/threads3/framework/policy"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
)

type hook struct {
	mu   sync.Mutex
	got  []string
	auth []string
	ts   *httptest.Server
}

func newHook(t *testing.T) *hook {
	h := &hook{}
	h.ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		h.mu.Lock()
		h.got = append(h.got, string(b))
		h.auth = append(h.auth, r.Header.Get("Authorization")+"|"+r.Header.Get("X-A2A-Notification-Token")+"|"+r.Header.Get("Content-Type"))
		h.mu.Unlock()
	}))
	t.Cleanup(h.ts.Close)
	return h
}

func (h *hook) wait(t *testing.T, state string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		h.mu.Lock()
		for _, g := range h.got {
			if strings.Contains(g, state) {
				h.mu.Unlock()
				return
			}
		}
		h.mu.Unlock()
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("no %s notification: %v", state, h.got)
}

func withPush(t *testing.T, path string) func(*a2a.Config) {
	return func(c *a2a.Config) {
		p, err := a2a.NewPusher(a2a.PusherConfig{Engine: c.Engine, Path: path, Client: http.DefaultClient}) // tests post to loopback
		if err != nil {
			t.Fatal(err)
		}
		p.Start()
		t.Cleanup(p.Close)
		c.Push = p
		c.ExtendedCard = func(ctx context.Context, card a2a.AgentCard) (a2a.AgentCard, bool) {
			card.Skills = append(card.Skills, a2a.AgentSkill{ID: "internal", Name: "internal", Description: "for members", Tags: []string{"x"}})
			return card, true
		}
	}
}

// Push notifications (spec §3.1.7, §4.3): a webhook registered with
// SendMessage gets statusUpdate POSTs with its credentials; configs are
// dropped once the task ends.
func TestPushNotifications(t *testing.T) {
	h := newHook(t)
	f := setupWith(t, policy.ModeFullAuto, []fake.Step{{Message: text("done")}}, withPush(t, filepath.Join(t.TempDir(), "push.json")))
	res, e := f.rpc("SendMessage", map[string]any{"message": msg("m1", "hi", nil)["message"], "configuration": map[string]any{
		"returnImmediately": true,
		"taskPushNotificationConfig": map[string]any{"url": h.ts.URL + "/hook", "token": "tk-1",
			"authentication": map[string]any{"scheme": "Bearer", "credentials": "secret-1"}}}}, "1.0")
	if e != nil {
		t.Fatalf("send: %+v", e)
	}
	tk := taskOf(t, res)
	h.wait(t, a2a.StateCompleted)
	h.mu.Lock()
	if h.auth[len(h.auth)-1] != "Bearer secret-1|tk-1|application/a2a+json" || !strings.Contains(h.got[len(h.got)-1], `"statusUpdate"`) || !strings.Contains(h.got[len(h.got)-1], tk.ID) {
		t.Fatalf("delivery: %v %v", h.auth, h.got)
	}
	h.mu.Unlock()
	deadline := time.Now().Add(5 * time.Second)
	for {
		res, _ := f.rpc("ListTaskPushNotificationConfigs", map[string]any{"taskId": tk.ID}, "1.0")
		if strings.Contains(string(res), `"configs":[]`) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("configs kept after the task ended: %s", res)
		}
		time.Sleep(20 * time.Millisecond)
	}
	// card capabilities and the extended card
	resp, _ := http.Get(f.ts.URL + "/.well-known/agent-card.json")
	var card a2a.AgentCard
	json.NewDecoder(resp.Body).Decode(&card)
	resp.Body.Close()
	if !card.Capabilities.PushNotifications || !card.Capabilities.ExtendedAgentCard {
		t.Fatalf("capabilities: %+v", card.Capabilities)
	}
	res, e = f.rpc("GetExtendedAgentCard", map[string]any{}, "1.0")
	if e != nil || !strings.Contains(string(res), `"internal"`) {
		t.Fatalf("extended card: %s %+v", res, e)
	}
	// a bad webhook is refused before any work starts
	if _, e := f.rpc("SendMessage", map[string]any{"message": msg("m2", "hi", nil)["message"], "configuration": map[string]any{
		"taskPushNotificationConfig": map[string]any{"url": "ftp://x"}}}, "1.0"); e == nil || e.Code != a2a.CodeInvalidParams {
		t.Fatalf("bad url: %+v", e)
	}
}

// CRUD on a task waiting for approval; credentials never come back.
func TestPushConfigCRUD(t *testing.T) {
	h := newHook(t)
	f := setupWith(t, policy.ModeSuggest, []fake.Step{{Message: &schema.Message{ID: "c", Role: schema.RoleAssistant, StopReason: schema.StopToolUse,
		Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "danger", Input: json.RawMessage(`{}`)}}}}}, withPush(t, ""))
	res, _ := f.rpc("SendMessage", msg("m1", "do it", nil), "1.0")
	tk := taskOf(t, res)
	res, e := f.rpc("CreateTaskPushNotificationConfig", map[string]any{"taskId": tk.ID, "id": "p1", "url": h.ts.URL,
		"authentication": map[string]any{"scheme": "Bearer", "credentials": "s3cret"}}, "1.0")
	if e != nil || strings.Contains(string(res), "s3cret") || !strings.Contains(string(res), `"p1"`) {
		t.Fatalf("create: %s %+v", res, e)
	}
	h.wait(t, a2a.StateInputRequired) // current state is pushed at once
	if res, e := f.rpc("GetTaskPushNotificationConfig", map[string]any{"taskId": tk.ID, "id": "p1"}, "1.0"); e != nil || strings.Contains(string(res), "s3cret") {
		t.Fatalf("get: %s %+v", res, e)
	}
	if _, e := f.rpc("GetTaskPushNotificationConfig", map[string]any{"taskId": tk.ID, "id": "nope"}, "1.0"); e == nil || e.Code != a2a.CodeTaskNotFound {
		t.Fatalf("get missing: %+v", e)
	}
	if _, e := f.rpc("CreateTaskPushNotificationConfig", map[string]any{"taskId": "run_ghost", "url": h.ts.URL}, "1.0"); e == nil || e.Code != a2a.CodeTaskNotFound {
		t.Fatalf("unknown task: %+v", e)
	}
	for i := 0; i < 2; i++ { // idempotent
		if _, e := f.rpc("DeleteTaskPushNotificationConfig", map[string]any{"taskId": tk.ID, "id": "p1"}, "1.0"); e != nil {
			t.Fatalf("delete: %+v", e)
		}
	}
	if res, _ := f.rpc("ListTaskPushNotificationConfigs", map[string]any{"taskId": tk.ID}, "1.0"); !strings.Contains(string(res), `"configs":[]`) {
		t.Fatalf("list: %s", res)
	}
	_ = f.e.Cancel(runtime.WithScope(t.Context(), "local"), tk.ID)
}

// File parts: images become image blocks, text files text, URLs references;
// other types are refused.
func TestFileParts(t *testing.T) {
	f := setup(t, policy.ModeFullAuto, []fake.Step{{Message: text("seen")}, {Message: text("pdf seen")}})
	png := append([]byte("\x89PNG\r\n\x1a\n"), make([]byte, 32)...)
	parts := []any{
		map[string]any{"text": "look"},
		map[string]any{"raw": base64.StdEncoding.EncodeToString(png), "filename": "a.png", "mediaType": "image/png"},
		map[string]any{"raw": base64.StdEncoding.EncodeToString([]byte("a,b\n1,2")), "filename": "t.csv", "mediaType": "text/csv"},
		map[string]any{"url": "https://example.com/report.pdf", "filename": "report.pdf", "mediaType": "application/pdf"},
	}
	res, e := f.rpc("SendMessage", map[string]any{"message": map[string]any{"messageId": "f1", "role": "ROLE_USER", "parts": parts}}, "1.0")
	if e != nil {
		t.Fatalf("send: %+v", e)
	}
	tk := taskOf(t, res)
	v, _ := f.e.Get(runtime.WithScope(t.Context(), "local"), tk.ID)
	var kinds []string
	for _, b := range v.Messages[0].Message.Content {
		kinds = append(kinds, string(b.Type)+":"+b.MediaType+":"+strings.SplitN(b.Text, "\n", 2)[0])
	}
	got := strings.Join(kinds, " | ")
	if !strings.Contains(got, "image:image/png:") || !strings.Contains(got, `<file name="t.csv" type="text/csv">`) || !strings.Contains(got, "https://example.com/report.pdf") {
		t.Fatalf("blocks: %s", got)
	}
	bin := base64.StdEncoding.EncodeToString([]byte{0, 1, 2, 3, 0xff, 0xfe})
	if _, e := f.rpc("SendMessage", map[string]any{"message": map[string]any{"messageId": "f2", "role": "ROLE_USER",
		"parts": []any{map[string]any{"raw": bin, "filename": "x.bin", "mediaType": "application/octet-stream"}}}}, "1.0"); e == nil || e.Code != a2a.CodeContentTypeNotSupport {
		t.Fatalf("binary: %+v", e)
	}
	// a PDF becomes a document block
	pdf := base64.StdEncoding.EncodeToString([]byte("%PDF-1.7\n%binary"))
	res, e = f.rpc("SendMessage", map[string]any{"message": map[string]any{"messageId": "f3", "role": "ROLE_USER",
		"parts": []any{map[string]any{"raw": pdf, "filename": "x.pdf", "mediaType": "application/pdf"}}}}, "1.0")
	if e != nil {
		t.Fatalf("pdf: %+v", e)
	}
	pv, _ := f.e.Get(runtime.WithScope(t.Context(), "local"), taskOf(t, res).ID)
	if b := pv.Messages[0].Message.Content; len(b) == 0 || b[len(b)-1].Type != schema.BlockDocument || b[len(b)-1].Name != "x.pdf" {
		t.Fatalf("pdf blocks: %+v", b)
	}
}
