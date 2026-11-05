package middleware_test

import (
	"context"
	"strings"
	"testing"

	"github.com/threads3/framework/middleware"
	"github.com/threads3/framework/middleware/mwtest"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/runtime"
	"github.com/threads3/framework/schema"
)

func TestPII(t *testing.T) {
	p := middleware.PII{}
	c := &runtime.ModelCall{Request: &model.Request{Messages: []schema.Message{
		{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "我是 a.b@example.com，电话13812345678，身份证 110101199003071234"}}},
	}}}
	orig := c.Request.Messages[0].Content[0].Text
	if err := p.BeforeModel(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	got := c.Request.Messages[0].Content[0].Text
	if strings.Contains(got, "example.com") || strings.Contains(got, "13812345678") || strings.Contains(got, "110101199003071234") ||
		!strings.Contains(got, "[EMAIL]") || !strings.Contains(got, "[PHONE]") || !strings.Contains(got, "[ID_CARD]") {
		t.Fatalf("masked: %s", got)
	}
	if orig == got {
		t.Fatal("no change")
	}
	reply := &schema.Message{Content: []schema.Block{{Type: schema.BlockText, Text: "已发到 a.b@example.com"}}}
	h := middleware.PII{Strategy: "hash", Reply: true}
	_ = h.AfterModel(context.Background(), &runtime.ModelCall{}, reply)
	if !strings.HasPrefix(strings.TrimPrefix(reply.Content[0].Text, "已发到 "), "[EMAIL:") {
		t.Fatalf("hash: %s", reply.Content[0].Text)
	}
	mwtest.Check(t, []runtime.Middleware{middleware.PII{}}, mwtest.DefaultCases()...)
}

func TestPIIBlock(t *testing.T) {
	p := middleware.PII{Strategy: "block"}
	c := &runtime.ModelCall{Request: &model.Request{Messages: []schema.Message{
		{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "我的手机 13812345678"}}},
	}}}
	if out := runtime.RunBeforeModel(context.Background(), []runtime.Middleware{p}, c, true); out.Finish == nil {
		t.Fatal("a message with PII must end the run")
	}
	reply := &schema.Message{Content: []schema.Block{{Type: schema.BlockText, Text: "他的邮箱是 x@y.com"}}}
	_ = p.AfterModel(context.Background(), &runtime.ModelCall{}, reply)
	if len(reply.Content) != 1 || strings.Contains(reply.Content[0].Text, "x@y.com") || !strings.Contains(reply.Content[0].Text, "已拦截") {
		t.Fatalf("reply: %+v", reply.Content)
	}
}
