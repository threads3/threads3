package model_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

func TestNewStreamDeliversDeltasThenTheMessage(t *testing.T) {
	s := model.NewStream(context.Background(), func(ctx context.Context, emit func(model.StreamEvent) error) (*schema.Message, error) {
		for _, w := range []string{"hel", "lo"} {
			if err := emit(model.StreamEvent{Type: model.EventTextDelta, Delta: w}); err != nil {
				return nil, err
			}
		}
		return &schema.Message{Content: []schema.Block{{Type: schema.BlockText, Text: "hello"}}}, nil
	})
	var deltas []string
	msg, err := model.Collect(s, func(ev model.StreamEvent) { deltas = append(deltas, ev.Delta) })
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(deltas, "") != "hello" || schema.Text(msg.Content) != "hello" {
		t.Fatalf("deltas %q message %q", deltas, schema.Text(msg.Content))
	}
	if msg.Role != schema.RoleAssistant || msg.StopReason != schema.StopEndTurn {
		t.Fatalf("defaults: role %q stop %q", msg.Role, msg.StopReason)
	}
	if _, err := s.Recv(); !errors.Is(err, io.EOF) {
		t.Fatalf("after the end: %v", err)
	}
}

func TestNewStreamToolUseStopReasonAndErrors(t *testing.T) {
	s := model.NewStream(context.Background(), func(context.Context, func(model.StreamEvent) error) (*schema.Message, error) {
		return &schema.Message{Content: []schema.Block{{Type: schema.BlockToolUse, ToolCallID: "c1", ToolName: "x"}}}, nil
	})
	if msg, err := model.Collect(s, nil); err != nil || msg.StopReason != schema.StopToolUse {
		t.Fatalf("%v %+v", err, msg)
	}
	boom := schema.Errorf(schema.CodeRateLimited, "slow down")
	s = model.NewStream(context.Background(), func(context.Context, func(model.StreamEvent) error) (*schema.Message, error) {
		return nil, boom
	})
	if _, err := model.Collect(s, nil); !errors.Is(err, schema.CodeRateLimited) {
		t.Fatalf("producer error: %v", err)
	}
}

func TestNewStreamCloseCancelsTheProducer(t *testing.T) {
	stopped := make(chan error, 1)
	s := model.NewStream(context.Background(), func(ctx context.Context, emit func(model.StreamEvent) error) (*schema.Message, error) {
		for {
			if err := emit(model.StreamEvent{Type: model.EventTextDelta, Delta: "."}); err != nil {
				stopped <- err
				return nil, err
			}
		}
	})
	if _, err := s.Recv(); err != nil {
		t.Fatal(err)
	}
	s.Close()
	select {
	case err := <-stopped:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("emit after Close: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the producer kept running after Close")
	}
}

func ExampleFromFunc() {
	// any request → message function becomes a Model: a non-streaming
	// API, a local model, a router
	echo := model.FromFunc(model.Info{Provider: "local", Model: "echo"}, model.Capabilities{MaxContext: 8192},
		func(ctx context.Context, req *model.Request) (*schema.Message, error) {
			last := req.Messages[len(req.Messages)-1]
			return &schema.Message{Content: []schema.Block{{Type: schema.BlockText, Text: "you said: " + schema.Text(last.Content)}}}, nil
		})
	s, _ := echo.Stream(context.Background(), &model.Request{Messages: []schema.Message{
		{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: "hi"}}}}})
	msg, _ := model.Collect(s, nil)
	fmt.Println(schema.Text(msg.Content))
	// Output: you said: hi
}
