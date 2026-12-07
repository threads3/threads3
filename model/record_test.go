package model

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/schema"
)

type staticModel struct{ msg *schema.Message }

func (m staticModel) Info() Info { return Info{Provider: "static", Model: "one"} }
func (m staticModel) Capabilities() Capabilities {
	return Capabilities{MaxContext: 100}
}
func (m staticModel) Stream(context.Context, *Request) (Stream, error) {
	return &doneStream{message: m.msg}, nil
}

type doneStream struct {
	message *schema.Message
	done    bool
}

func (s *doneStream) Recv() (StreamEvent, error) {
	if s.done {
		return StreamEvent{}, io.EOF
	}
	s.done = true
	return StreamEvent{Type: EventMessageDone, Message: s.message}, nil
}

func (s *doneStream) Close() error { return nil }

func TestRecordReplay(t *testing.T) {
	dir := t.TempDir()
	msg := &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "answer"}}}
	rec, err := Record(staticModel{msg: msg}, dir)
	if err != nil {
		t.Fatal(err)
	}
	req := &Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}}}
	stream, err := rec.Stream(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Collect(stream, nil)
	if err != nil || got.Content[0].Text != "answer" {
		t.Fatalf("%+v %v", got, err)
	}
	rep, err := Replay(dir)
	if err != nil {
		t.Fatal(err)
	}
	stream, err = rep.Stream(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	got, err = Collect(stream, nil)
	if err != nil || got.Content[0].Text != "answer" {
		t.Fatalf("%+v %v", got, err)
	}
	if _, err := rep.Stream(context.Background(), req); err == nil || !strings.Contains(err.Error(), "mismatch") {
		t.Fatalf("expected consumed mismatch: %v", err)
	}
}

func TestReplayMismatchDiff(t *testing.T) {
	dir := t.TempDir()
	msg := &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "answer"}}}
	rec, err := Record(staticModel{msg: msg}, dir)
	if err != nil {
		t.Fatal(err)
	}
	req := &Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "recorded"}}}}}
	stream, err := rec.Stream(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Collect(stream, nil); err != nil {
		t.Fatal(err)
	}
	rep, err := Replay(dir)
	if err != nil {
		t.Fatal(err)
	}
	other := &Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "different"}}}}}
	_, err = rep.Stream(context.Background(), other)
	if err == nil || !strings.Contains(err.Error(), "recorded") || !strings.Contains(err.Error(), "different") {
		t.Fatalf("missing diff: %v", err)
	}
}

type streamErrorModel struct{ err error }

func (m streamErrorModel) Info() Info                 { return Info{Provider: "static", Model: "err"} }
func (m streamErrorModel) Capabilities() Capabilities { return Capabilities{} }
func (m streamErrorModel) Stream(context.Context, *Request) (Stream, error) {
	return nil, m.err
}

func TestRecordReplayStreamConstructorError(t *testing.T) {
	dir := t.TempDir()
	rec, err := Record(streamErrorModel{err: errors.New("provider down")}, dir)
	if err != nil {
		t.Fatal(err)
	}
	req := &Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}}}
	if _, err := rec.Stream(context.Background(), req); err == nil {
		t.Fatal("recorded error missing")
	}
	rep, err := Replay(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rep.Stream(context.Background(), req); err == nil || !strings.Contains(err.Error(), "provider down") {
		t.Fatalf("replayed error %v", err)
	}
}

type failStream struct{ err error }

func (s *failStream) Recv() (StreamEvent, error) { return StreamEvent{}, s.err }
func (s *failStream) Close() error               { return nil }

type midstreamErrorModel struct{ err error }

func (m midstreamErrorModel) Info() Info                 { return Info{Provider: "static", Model: "err"} }
func (m midstreamErrorModel) Capabilities() Capabilities { return Capabilities{} }
func (m midstreamErrorModel) Stream(context.Context, *Request) (Stream, error) {
	return &failStream{err: m.err}, nil
}

func TestReplayPreservesFallbackableErrors(t *testing.T) {
	rateLimited := schema.Errorf(schema.CodeRateLimited, "slow down")
	req := &Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}}}
	for name, inner := range map[string]Model{
		"constructor": streamErrorModel{err: rateLimited},
		"midstream":   midstreamErrorModel{err: rateLimited},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			rec, err := Record(inner, dir)
			if err != nil {
				t.Fatal(err)
			}
			stream, err := rec.Stream(context.Background(), req)
			if err == nil {
				_, err = Collect(stream, nil)
			}
			if err == nil {
				t.Fatal("recorded error missing")
			}
			rep, err := Replay(dir)
			if err != nil {
				t.Fatal(err)
			}
			stream, err = rep.Stream(context.Background(), req)
			if err == nil {
				_, err = Collect(stream, nil)
			}
			if err == nil || !Fallbackable(err) {
				t.Fatalf("replayed error %v is not fallbackable", err)
			}
		})
	}
}

type captureModel struct{ url string }

func (m captureModel) Info() Info                 { return Info{Provider: "capture", Model: "one"} }
func (m captureModel) Capabilities() Capabilities { return Capabilities{} }
func (m captureModel) Stream(ctx context.Context, _ *Request) (Stream, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, m.url+"?token=secret", strings.NewReader(`{"prompt":"hi"}`))
	if err != nil {
		return nil, err
	}
	resp, err := CaptureDo(ctx, http.DefaultClient, req, []byte(`{"prompt":"hi"}`))
	if err != nil {
		return nil, err
	}
	_, _ = io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return &doneStream{message: &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "answer"}}}}, nil
}

func TestRecordReplacesExistingTape(t *testing.T) {
	dir := t.TempDir()
	req := &Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}}}
	for _, answer := range []string{"old", "new"} {
		m, err := Record(staticModel{msg: &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: answer}}}}, dir)
		if err != nil {
			t.Fatal(err)
		}
		stream, err := m.Stream(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := Collect(stream, nil); err != nil {
			t.Fatal(err)
		}
	}
	r, err := Replay(dir)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := r.Stream(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Collect(stream, nil)
	if err != nil || schema.Text(got.Content) != "new" {
		t.Fatalf("%+v %v", got, err)
	}
}

func TestRecordSetupErrorKeepsExistingTape(t *testing.T) {
	dir := t.TempDir()
	m, err := Record(staticModel{msg: &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "answer"}}}}, dir)
	if err != nil {
		t.Fatal(err)
	}
	req := &Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}}}
	stream, err := m.Stream(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Collect(stream, nil); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(dir, "model.json"), 0o400); err != nil {
		t.Fatal(err)
	}
	if _, err := Record(staticModel{}, dir); err == nil {
		t.Fatal("expected metadata write error")
	}
	before, err := os.ReadFile(filepath.Join(dir, replayTapeFile))
	if err != nil {
		t.Fatal(err)
	}
	if len(strings.TrimSpace(string(before))) == 0 {
		t.Fatal("failed recording setup erased the tape")
	}
}

func TestReplayRejectsMismatchedTapeGeneration(t *testing.T) {
	dir := t.TempDir()
	msg := &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "answer"}}}
	m, err := Record(staticModel{msg: msg}, dir)
	if err != nil {
		t.Fatal(err)
	}
	req := &Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}}}
	stream, err := m.Stream(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Collect(stream, nil); err != nil {
		t.Fatal(err)
	}
	oldMeta, err := os.ReadFile(filepath.Join(dir, replayModelFile))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Record(staticModel{msg: msg}, dir); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, replayModelFile), oldMeta, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Replay(dir); err == nil || !strings.Contains(err.Error(), "generation differ") {
		t.Fatalf("expected generation mismatch: %v", err)
	}
}

func TestReplayIgnoresRuntimeMessageIdentity(t *testing.T) {
	dir := t.TempDir()
	m, err := Record(staticModel{msg: &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "answer"}}}}, dir)
	if err != nil {
		t.Fatal(err)
	}
	req := &Request{Messages: []schema.Message{{ID: "recorded", Role: schema.RoleUser, CreatedAt: time.Now(), Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}}}
	stream, err := m.Stream(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Collect(stream, nil); err != nil {
		t.Fatal(err)
	}
	r, err := Replay(dir)
	if err != nil {
		t.Fatal(err)
	}
	req.Messages[0].ID = "replayed"
	req.Messages[0].CreatedAt = time.Now().Add(time.Hour)
	stream, err = r.Stream(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	got, err := Collect(stream, nil)
	if err != nil {
		t.Fatal(err)
	}
	if schema.Text(got.Content) != "answer" {
		t.Fatalf("%+v", got)
	}
}

func TestRecordIncludesRedactedHTTPAttempts(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer ts.Close()
	dir := t.TempDir()
	rec, err := Record(captureModel{url: ts.URL}, dir)
	if err != nil {
		t.Fatal(err)
	}
	req := &Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}}}
	stream, err := rec.Stream(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Collect(stream, nil); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "tape.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	if !strings.Contains(text, `"http"`) || strings.Contains(text, "token=secret") || !strings.Contains(text, `{\"ok\":true}`) {
		t.Fatalf("tape missing redacted HTTP attempt: %s", text)
	}
}
