package runtime_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/integrations/model/openai"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/modelio"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
)

const ioSSE = "data: {\"id\":\"c1\",\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"pong\"},\"finish_reason\":null}]}\n\n" +
	"data: {\"id\":\"c1\",\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n" +
	"data: [DONE]\n\n"

func TestModelIORecordsTheRawExchange(t *testing.T) {
	var hits int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits++
		_, _ = io.ReadAll(r.Body)
		if hits == 1 {
			w.WriteHeader(http.StatusTooManyRequests) // retried: both attempts are kept
			_, _ = w.Write([]byte(`{"error":{"message":"slow down"}}`))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(ioSSE))
	}))
	defer srv.Close()
	m := openai.New(openai.Config{APIKey: "sk-secret-never-logged", BaseURL: srv.URL + "/v1?key=also-secret", Model: "m"})
	store := modelio.Open(t.TempDir(), 0)
	record := true
	e, err := runtime.New(context.Background(), runtime.Config{Store: testStore(t), Models: map[string]model.Model{"fake": m},
		DefaultModel: "fake", Workdir: t.TempDir(), Retry: fastRetry(), ModelIO: store,
		RecordModelIO: func(agent.Definition) bool { return record }})
	if err != nil {
		t.Fatal(err)
	}
	defer e.Close()
	def := autoDef()
	def.Instructions = "SYSTEM-MARKER"
	ref, err := e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("ping")})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.WaitTerminal(context.Background(), ref.RunID); err != nil {
		t.Fatal(err)
	}
	evs, _ := e.ReadEvents(context.Background(), ref.RunID, 0, 500)
	var sum modelio.Summary
	for _, ev := range evs {
		if ev.Type == schema.EventModelIO {
			_ = json.Unmarshal(ev.Data, &sum)
		}
	}
	if sum.ID == "" || sum.Kind != "turn" || sum.Attempts != 2 || sum.Status != 200 {
		t.Fatalf("summary %+v", sum)
	}
	ex, err := e.ModelIO(context.Background(), ref.RunID, sum.ID)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(ex)
	if strings.Contains(string(raw), "sk-secret") || strings.Contains(string(raw), "also-secret") {
		t.Fatal("credentials leaked into the record")
	}
	a0, a1 := ex.Attempts[0], ex.Attempts[1]
	if a0.Status != 429 || !strings.Contains(a0.Response, "slow down") || a0.Method != "POST" || a1.URL != srv.URL+"/v1" {
		t.Fatalf("attempt 0 %+v", a0)
	}
	if !strings.Contains(a1.Request, "SYSTEM-MARKER") || !strings.Contains(a1.Request, `"ping"`) || !strings.Contains(a1.Response, `"pong"`) || a1.ResponseBytes != len(ioSSE) {
		t.Fatalf("attempt 1 %+v", a1)
	}
	if _, err := e.ModelIO(context.Background(), "run_other", sum.ID); err == nil {
		t.Fatal("a record must not be readable through another run")
	}

	record = false
	ref, _ = e.Submit(context.Background(), runtime.SubmitRequest{Definition: def, Input: runtime.TextInput("ping")})
	_, _ = e.WaitTerminal(context.Background(), ref.RunID)
	evs, _ = e.ReadEvents(context.Background(), ref.RunID, 0, 500)
	for _, ev := range evs {
		if ev.Type == schema.EventModelIO {
			t.Fatal("runs that are not selected must not be recorded")
		}
	}
}
