package router

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/model/catalog"
	"github.com/threads3/threads3/schema"
)

func testCatalog(t *testing.T) catalog.Catalog {
	t.Helper()
	c, err := catalog.LoadCatalog(strings.NewReader(`{"version":1,"models":[
{"provider":"test","id":"free","display":"Free","context":1000,"max_output":100,"inputs":["text"],"features":{"tools":true,"parallel_tools":true,"structured_output":true},"price":{"input_per_mtok":0,"output_per_mtok":0},"price_known":true},
{"provider":"test","id":"cheap","display":"Cheap","context":1000,"max_output":100,"inputs":["text"],"features":{"tools":true,"parallel_tools":true,"structured_output":true},"price":{"input_per_mtok":1,"output_per_mtok":1}},
{"provider":"test","id":"expensive","display":"Expensive","context":100000,"max_output":100,"inputs":["text","image"],"features":{"tools":true,"parallel_tools":true,"thinking":true,"structured_output":true},"price":{"input_per_mtok":10,"output_per_mtok":10}}
]}`))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

type resolver struct {
	used []string
	errs map[string]error
}

func (r *resolver) resolve(_ context.Context, spec string) (model.Model, error) {
	r.used = append(r.used, spec)
	_, id, _ := strings.Cut(spec, ":")
	if err := r.errs[spec]; err != nil {
		return model.FromFunc(model.Info{Provider: "test", Model: id}, model.Capabilities{Tools: true}, func(context.Context, *model.Request) (*schema.Message, error) {
			return nil, err
		}), nil
	}
	return model.FromFunc(model.Info{Provider: "test", Model: id}, model.Capabilities{
		Tools: true, ParallelTools: true, Thinking: true, Images: true, MaxContext: 100000, MaxOutput: 100, StructuredOutput: true,
	}, func(context.Context, *model.Request) (*schema.Message, error) {
		return &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: id}}}, nil
	}), nil
}

func runPicked(t *testing.T, m model.Model, req *model.Request) string {
	t.Helper()
	st, err := m.Stream(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	msg, err := model.Collect(st, nil)
	if err != nil {
		t.Fatal(err)
	}
	return msg.Content[0].Text
}

func TestPoolCostCapabilityAndContextRouting(t *testing.T) {
	res := &resolver{}
	pool := Pool{Catalog: testCatalog(t), Candidates: []string{"test:expensive", "test:cheap", "test:free"}, Resolve: res.resolve}
	picked, err := pool.Pick(context.Background(), &model.Request{Messages: []schema.Message{{Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	if got := runPicked(t, picked, &model.Request{}); got != "free" {
		t.Fatalf("cost pick %q want free", got)
	}

	imageReq := &model.Request{Messages: []schema.Message{{Content: []schema.Block{{Type: schema.BlockImage, Data: []byte("x")}}}}}
	picked, err = pool.Pick(context.Background(), imageReq)
	if err != nil {
		t.Fatal(err)
	}
	if got := runPicked(t, picked, &model.Request{}); got != "expensive" {
		t.Fatalf("capability pick %q want expensive", got)
	}

	longReq := &model.Request{Messages: []schema.Message{{Content: []schema.Block{{Type: schema.BlockText, Text: strings.Repeat("x", 5000)}}}}}
	picked, err = pool.Pick(context.Background(), longReq)
	if err != nil {
		t.Fatal(err)
	}
	if got := runPicked(t, picked, &model.Request{}); got != "expensive" {
		t.Fatalf("context pick %q want expensive", got)
	}
}

func TestPoolStructuredThinkingAndNoCandidate(t *testing.T) {
	res := &resolver{}
	pool := Pool{Catalog: testCatalog(t), Candidates: []string{"test:cheap", "test:expensive"}, Resolve: res.resolve}
	picked, err := pool.Pick(context.Background(), &model.Request{Thinking: &model.Thinking{}})
	if err != nil {
		t.Fatal(err)
	}
	if got := runPicked(t, picked, &model.Request{}); got != "expensive" {
		t.Fatalf("thinking pick %q want expensive", got)
	}

	pool.Candidates = []string{"test:cheap"}
	_, err = pool.Pick(context.Background(), &model.Request{Thinking: &model.Thinking{}})
	if err == nil || !strings.Contains(err.Error(), "no thinking") {
		t.Fatalf("expected capability rejection, got %v", err)
	}
}

func TestFailoverOnlyBeforeFirstEvent(t *testing.T) {
	retryable := schema.Errorf(schema.CodeProviderUnavailable, "try again")
	res := &resolver{errs: map[string]error{"test:cheap": retryable}}
	pool := Pool{Catalog: testCatalog(t), Candidates: []string{"test:cheap", "test:expensive"}, Resolve: res.resolve, Preference: PreferFirst}
	picked, err := pool.Pick(context.Background(), &model.Request{})
	if err != nil {
		t.Fatal(err)
	}
	if got := runPicked(t, picked, &model.Request{}); got != "expensive" {
		t.Fatalf("failover pick %q want expensive", got)
	}
}

func TestFailoverSkipsCapabilityMismatch(t *testing.T) {
	var primaryCalls, backupCalls int
	primary := model.FromFunc(model.Info{Provider: "test", Model: "text-only"}, model.Capabilities{Tools: true},
		func(context.Context, *model.Request) (*schema.Message, error) {
			primaryCalls++
			return &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "primary"}}}, nil
		})
	backup := model.FromFunc(model.Info{Provider: "test", Model: "vision"}, model.Capabilities{Tools: true, Images: true},
		func(context.Context, *model.Request) (*schema.Message, error) {
			backupCalls++
			return &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "backup"}}}, nil
		})
	chain := Failover(primary, backup)
	if !chain.Capabilities().Images {
		t.Fatal("failover capability union does not include the backup's image support")
	}
	req := &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockImage, MediaType: "image/png", Data: []byte("png")}}}}}
	if got := runPicked(t, chain, req); got != "backup" {
		t.Fatalf("capability failover result %q, want backup", got)
	}
	if primaryCalls != 0 || backupCalls != 1 {
		t.Fatalf("primary calls=%d backup calls=%d, want 0/1", primaryCalls, backupCalls)
	}
}

type openErrorModel struct {
	info model.Info
	caps model.Capabilities
	err  error
}

func (m openErrorModel) Info() model.Info                 { return m.info }
func (m openErrorModel) Capabilities() model.Capabilities { return m.caps }
func (m openErrorModel) Stream(context.Context, *model.Request) (model.Stream, error) {
	return nil, m.err
}

func TestFailoverDetectsNestedToolResultMedia(t *testing.T) {
	var primaryCalls, backupCalls int
	primary := model.FromFunc(model.Info{Provider: "test", Model: "text-only"}, model.Capabilities{Tools: true},
		func(context.Context, *model.Request) (*schema.Message, error) {
			primaryCalls++
			return &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "primary"}}}, nil
		})
	backup := model.FromFunc(model.Info{Provider: "test", Model: "vision"}, model.Capabilities{Tools: true, Images: true},
		func(context.Context, *model.Request) (*schema.Message, error) {
			backupCalls++
			return &schema.Message{Role: schema.RoleAssistant, Content: []schema.Block{{Type: schema.BlockText, Text: "backup"}}}, nil
		})
	req := &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, Content: []schema.Block{
		{Type: schema.BlockImage, MediaType: "image/png", Data: []byte("png")},
	}}}}}}
	if got := runPicked(t, Failover(primary, backup), req); got != "backup" {
		t.Fatalf("nested media failover result %q, want backup", got)
	}
	if primaryCalls != 0 || backupCalls != 1 {
		t.Fatalf("primary calls=%d backup calls=%d, want 0/1", primaryCalls, backupCalls)
	}
}

func TestFailoverAllCandidatesErrorStaysRetryable(t *testing.T) {
	primary := model.FromFunc(model.Info{Provider: "test", Model: "text-only"}, model.Capabilities{Tools: true},
		func(context.Context, *model.Request) (*schema.Message, error) {
			return &schema.Message{Role: schema.RoleAssistant}, nil
		})
	backup := openErrorModel{info: model.Info{Provider: "test", Model: "vision"}, caps: model.Capabilities{Tools: true, Images: true},
		err: schema.Errorf(schema.CodeRateLimited, "backup rate limited")}
	req := &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockImage, MediaType: "image/png", Data: []byte("png")}}}}}
	st, err := Failover(primary, backup).Stream(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	_, err = st.Recv()
	if err == nil {
		t.Fatal("rate-limited backup unexpectedly succeeded")
	}
	if !schema.IsRetryable(err) {
		t.Fatalf("joined failover error is not retryable: %v", err)
	}
}

func TestFailoverKeepsPreStreamFailureWhenBackendsAreSkipped(t *testing.T) {
	vision := model.FromFunc(model.Info{Provider: "test", Model: "vision"}, model.Capabilities{Tools: true, Images: true},
		func(context.Context, *model.Request) (*schema.Message, error) {
			return nil, schema.Errorf(schema.CodeRateLimited, "vision rate limited")
		})
	textOnly := model.FromFunc(model.Info{Provider: "test", Model: "text-only"}, model.Capabilities{Tools: true},
		func(context.Context, *model.Request) (*schema.Message, error) {
			return &schema.Message{Role: schema.RoleAssistant}, nil
		})
	req := &model.Request{Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockToolResult, Content: []schema.Block{
		{Type: schema.BlockImage, MediaType: "image/png", Data: []byte("png")},
	}}}}}}
	st, err := Failover(vision, textOnly).Stream(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	_, err = st.Recv()
	if err == nil {
		t.Fatal("rate-limited vision candidate unexpectedly succeeded")
	}
	if !schema.IsRetryable(err) {
		t.Fatalf("failover lost retryable pre-stream failure: %v", err)
	}
}

func TestVirtualModel(t *testing.T) {
	res := &resolver{}
	pool := Pool{Catalog: testCatalog(t), Candidates: []string{"test:cheap"}, Resolve: res.resolve}
	v := NewVirtual(model.Info{Provider: "auto", Model: "cheap"}, model.Capabilities{Tools: true}, pool)
	if got := runPicked(t, v, &model.Request{}); got != "cheap" {
		t.Fatalf("virtual result %q", got)
	}
	if len(res.used) == 0 {
		t.Fatal("resolver not used")
	}
	st, err := v.Stream(context.Background(), &model.Request{})
	if err != nil {
		t.Fatal(err)
	}
	msg, err := model.Collect(st, nil)
	_ = st.Close()
	if err != nil {
		t.Fatal(err)
	}
	if msg.Provider != "test" || msg.Model != "cheap" {
		t.Fatalf("routed identity = %q/%q", msg.Provider, msg.Model)
	}
}

func ExamplePool() {
	fmt.Println("candidates are filtered by capability/context, then cost-ordered")
	// Output: candidates are filtered by capability/context, then cost-ordered
}
