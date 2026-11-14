package hooks

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

type whStub struct {
	calls []WebhookPayload
	urls  []string
	ttl   []time.Duration
	resp  string
	err   error
}

func (s *whStub) fn(_ context.Context, url string, timeout time.Duration, p WebhookPayload) ([]byte, error) {
	s.calls = append(s.calls, p)
	s.urls = append(s.urls, url)
	s.ttl = append(s.ttl, timeout)
	if s.err != nil {
		return nil, s.err
	}
	return []byte(s.resp), nil
}

func whRunner(t *testing.T, s *whStub, rules ...Rule) *PolicyRunner {
	t.Helper()
	var opts []Option
	if s != nil {
		opts = append(opts, WithWebhook(s.fn))
	}
	pr, err := NewPolicyRunner(Policy{Rules: rules}, func(string) string { return "external_write" }, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return pr
}

func preWH(onErr string) Rule {
	return Rule{Name: "risk", Event: "pre", Action: "webhook", URL: "https://risk.example/check", OnError: onErr}
}

func TestWebhookPreDecisions(t *testing.T) {
	for _, tc := range []struct {
		resp   string
		want   Decision
		reason string
	}{
		{`{"decision":"allow"}`, DecNone, ""},
		{`{"decision":"ask","reason":"大额转账"}`, DecAsk, "大额转账"},
		{`{"decision":"deny","reason":"黑名单收款方"}`, DecDeny, "黑名单收款方"},
	} {
		s := &whStub{resp: tc.resp}
		out := whRunner(t, s, preWH("")).Pre(context.Background(), "pay", json.RawMessage(`{"amount":5}`), "run1", "task1", "")
		if out.Decision != tc.want || out.Reason != tc.reason {
			t.Fatalf("%s: got %v %q", tc.resp, out.Decision, out.Reason)
		}
		if len(out.Traces) != 1 || !strings.HasPrefix(out.Traces[0].Output, "webhook → ") {
			t.Fatalf("trace %+v", out.Traces)
		}
		p := s.calls[0]
		if p.Event != "pre" || p.Tool != "pay" || p.Effect != "external_write" || string(p.Input) != `{"amount":5}` ||
			p.RunID != "run1" || p.TaskID != "task1" || p.Rule != "risk" || p.Result != nil {
			t.Fatalf("payload %+v", p)
		}
		if s.ttl[0] != 5*time.Second || s.urls[0] != "https://risk.example/check" {
			t.Fatalf("ttl %v url %s", s.ttl[0], s.urls[0])
		}
	}
}

func TestWebhookPreFailures(t *testing.T) {
	fails := map[string]*whStub{
		"error":    {err: errors.New("dial tcp: timeout")},
		"bad json": {resp: `not json`},
		"unknown":  {resp: `{"decision":"maybe"}`},
		"nil fn":   nil,
	}
	for name, s := range fails {
		for onErr, want := range map[string]Decision{"": DecDeny, "deny": DecDeny, "ask": DecAsk, "allow": DecNone} {
			out := whRunner(t, s, preWH(onErr)).Pre(context.Background(), "pay", json.RawMessage(`{}`), "r", "t", "")
			if out.Decision != want {
				t.Fatalf("%s/on_error=%q: got %v", name, onErr, out.Decision)
			}
			if want != DecNone && !strings.HasPrefix(out.Reason, "the external review service is unavailable: ") {
				t.Fatalf("%s: reason %q", name, out.Reason)
			}
			if !strings.Contains(out.Traces[0].Output, "webhook failed") {
				t.Fatalf("%s: trace %q", name, out.Traces[0].Output)
			}
		}
	}
}

func TestWebhookSkippedAfterDeny(t *testing.T) {
	s := &whStub{resp: `{"decision":"allow"}`}
	out := whRunner(t, s, Rule{Event: "pre", Action: "deny", Message: "no"}, preWH("")).
		Pre(context.Background(), "pay", json.RawMessage(`{}`), "r", "t", "")
	if out.Decision != DecDeny || len(s.calls) != 0 {
		t.Fatalf("decision %v calls %d", out.Decision, len(s.calls))
	}
	// an allow from a webhook never loosens an earlier ask
	out = whRunner(t, s, Rule{Event: "pre", Action: "ask"}, preWH("")).
		Pre(context.Background(), "pay", json.RawMessage(`{}`), "r", "t", "")
	if out.Decision != DecAsk || len(s.calls) != 1 {
		t.Fatalf("decision %v calls %d", out.Decision, len(s.calls))
	}
}

func postWH(onErr string) Rule {
	return Rule{Event: "post", Action: "webhook", URL: "http://dlp.example/scan", TimeoutMS: 800, OnError: onErr}
}

func TestWebhookPost(t *testing.T) {
	s := &whStub{resp: `{"text":"name: ***","append":"已脱敏","error":true}`}
	out := whRunner(t, s, postWH("")).Post(context.Background(), "read", json.RawMessage(`{}`), "r", "t", "", "name: 张三", false)
	if out.Text == nil || *out.Text != "name: ***" || out.Append != "[hook] 已脱敏" || !out.IsError {
		t.Fatalf("%+v", out)
	}
	if p := s.calls[0]; p.Event != "post" || p.Result == nil || *p.Result != "name: 张三" || s.ttl[0] != 800*time.Millisecond {
		t.Fatalf("payload %+v ttl %v", p, s.ttl[0])
	}
	// {} = no change
	s = &whStub{resp: `{}`}
	out = whRunner(t, s, postWH("")).Post(context.Background(), "read", json.RawMessage(`{}`), "r", "t", "", "ok", false)
	if out.Text != nil || out.Append != "" || out.IsError || out.Traces[0].Output != "webhook → no change" {
		t.Fatalf("%+v", out)
	}
	// sees the text rewritten by an earlier rule
	s = &whStub{resp: `{}`}
	whRunner(t, s, Rule{Event: "post", Action: "redact", Pattern: `\d{11}`}, postWH("")).
		Post(context.Background(), "read", json.RawMessage(`{}`), "r", "t", "", "tel 13800138000", false)
	if *s.calls[0].Result != "tel ***" {
		t.Fatalf("webhook saw %q", *s.calls[0].Result)
	}
}

func TestWebhookPostFailures(t *testing.T) {
	big, _ := json.Marshal(map[string]string{"text": strings.Repeat("x", 256<<10+1)})
	for name, s := range map[string]*whStub{
		"error":    {err: errors.New("502")},
		"bad json": {resp: `[`},
		"too big":  {resp: string(big)},
		"nil fn":   nil,
	} {
		out := whRunner(t, s, postWH("")).Post(context.Background(), "read", json.RawMessage(`{}`), "r", "t", "", "secret", false)
		if out.Text == nil || *out.Text != blockedByWebhook || !out.IsError {
			t.Fatalf("%s default block: %+v", name, out)
		}
		out = whRunner(t, s, postWH("ignore")).Post(context.Background(), "read", json.RawMessage(`{}`), "r", "t", "", "secret", false)
		if out.Text != nil || out.IsError || !strings.Contains(out.Traces[0].Output, "ignore") {
			t.Fatalf("%s ignore: %+v", name, out)
		}
	}
}

func TestWebhookValidate(t *testing.T) {
	ok := []Rule{preWH(""), preWH("ask"), postWH("ignore"), postWH("block"),
		{Event: "pre", Action: "webhook", URL: "http://a.b", TimeoutMS: 500},
		{Event: "pre", Action: "webhook", URL: "http://a.b", TimeoutMS: 10000}}
	for _, r := range ok {
		if err := (Policy{Rules: []Rule{r}}).Validate(); err != nil {
			t.Fatalf("%+v: %v", r, err)
		}
	}
	bad := map[string]Rule{
		"no url":         {Event: "pre", Action: "webhook"},
		"scheme":         {Event: "pre", Action: "webhook", URL: "ftp://a.b/x"},
		"no host":        {Event: "pre", Action: "webhook", URL: "https:///x"},
		"userinfo":       {Event: "pre", Action: "webhook", URL: "https://u:p@a.b/x"},
		"long url":       {Event: "pre", Action: "webhook", URL: "https://a.b/" + strings.Repeat("x", 2048)},
		"timeout low":    {Event: "pre", Action: "webhook", URL: "https://a.b", TimeoutMS: 499},
		"timeout high":   {Event: "pre", Action: "webhook", URL: "https://a.b", TimeoutMS: 10001},
		"pre on_error":   {Event: "pre", Action: "webhook", URL: "https://a.b", OnError: "block"},
		"post on_error":  {Event: "post", Action: "webhook", URL: "https://a.b", OnError: "deny"},
		"url on deny":    {Event: "pre", Action: "deny", URL: "https://a.b"},
		"timeout on ask": {Event: "pre", Action: "ask", TimeoutMS: 1000},
		"onerr on trunc": {Event: "post", Action: "truncate", Max: 5, OnError: "ignore"},
	}
	for name, r := range bad {
		if err := (Policy{Rules: []Rule{r}}).Validate(); err == nil {
			t.Fatalf("%s: accepted", name)
		}
	}
	five := Policy{Rules: []Rule{preWH(""), preWH(""), postWH(""), postWH(""), preWH("")}}
	if err := five.Validate(); err == nil || !strings.Contains(err.Error(), "at most 4") {
		t.Fatalf("5 webhooks: %v", err)
	}
	if _, err := ParsePolicy([]byte(`{"rules":[{"event":"pre","action":"webhook","url":"https://a.b","timeout_ms":900,"on_error":"ask"}]}`)); err != nil {
		t.Fatal(err)
	}
}
