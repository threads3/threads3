package a2a

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
)

// Client calls a remote A2A agent over the JSON-RPC binding (SendMessage,
// GetTask, CancelTask). The caller provides the HTTP client (SSRF guards,
// timeouts); nil = http.DefaultClient.
type Client struct {
	URL   string // the agent's JSON-RPC endpoint
	Token string // bearer token ("" = none)
	HTTP  *http.Client
	ids   atomic.Int64
}

// Send sends text as a user message (contextID continues a conversation,
// "" starts one). With wait=false the agent answers at once with the
// task (returnImmediately); messageID makes the send idempotent.
func (c *Client) Send(ctx context.Context, messageID, contextID, text string, wait bool) (Task, error) {
	req := SendMessageRequest{Message: Message{MessageID: messageID, ContextID: contextID, Role: RoleUser, Parts: []Part{TextPart(text)}}}
	if !wait {
		req.Configuration = &SendMessageConfiguration{ReturnImmediately: true}
	}
	var raw json.RawMessage
	if err := c.call(ctx, "SendMessage", req, &raw); err != nil {
		return Task{}, err
	}
	// {"task": Task} (1.0) or the bare task
	var wrapped struct {
		Task *Task `json:"task"`
	}
	if json.Unmarshal(raw, &wrapped) == nil && wrapped.Task != nil {
		return *wrapped.Task, nil
	}
	var t Task
	err := json.Unmarshal(raw, &t)
	return t, err
}

// Get returns a task.
func (c *Client) Get(ctx context.Context, id string) (Task, error) {
	var t Task
	err := c.call(ctx, "GetTask", map[string]any{"id": id}, &t)
	return t, err
}

// Cancel cancels a task.
func (c *Client) Cancel(ctx context.Context, id string) (Task, error) {
	var t Task
	err := c.call(ctx, "CancelTask", map[string]any{"id": id}, &t)
	return t, err
}

func (c *Client) call(ctx context.Context, method string, params, out any) error {
	body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": c.ids.Add(1), "method": method, "params": params})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.URL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("A2A-Version", "1.0")
	if c.Token != "" {
		req.Header.Set("Authorization", "Bearer "+c.Token)
	}
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("a2a: %s: HTTP %d: %s", method, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var r struct {
		Result json.RawMessage `json:"result"`
		Error  *RPCError       `json:"error"`
	}
	if err := json.Unmarshal(raw, &r); err != nil {
		return fmt.Errorf("a2a: %s: %w", method, err)
	}
	if r.Error != nil {
		return fmt.Errorf("a2a: %s: %d %s", method, r.Error.Code, r.Error.Message)
	}
	return json.Unmarshal(r.Result, out)
}

// TaskText is the text a task produced: its artifacts, else the status
// message.
func TaskText(t Task) string {
	var b strings.Builder
	for _, a := range t.Artifacts {
		for _, p := range a.Parts {
			if p.Text != nil {
				b.WriteString(*p.Text)
			}
		}
	}
	if b.Len() == 0 && t.Status.Message != nil {
		for _, p := range t.Status.Message.Parts {
			if p.Text != nil {
				b.WriteString(*p.Text)
			}
		}
	}
	return b.String()
}

// RemoteTasks adapts a Client to background-task callers (deep's
// RemoteAgent): Start/Status/Update/Cancel with Task* statuses
// running|success|error|cancelled|waiting.
type RemoteTasks struct{ C *Client }

// Start sends text as a new conversation without waiting; key makes the
// send idempotent (it becomes the message id).
func (r RemoteTasks) Start(ctx context.Context, key, text string) (string, error) {
	t, err := r.C.Send(ctx, key, "", text, false)
	return t.ID, err
}

// Status maps the task state.
func (r RemoteTasks) Status(ctx context.Context, id string) (string, string, error) {
	t, err := r.C.Get(ctx, id)
	if err != nil {
		return "", "", err
	}
	switch t.Status.State {
	case StateCompleted:
		return "success", TaskText(t), nil
	case StateFailed, StateRejected:
		return "error", TaskText(t), nil
	case StateCanceled:
		return "cancelled", "", nil
	case StateInputRequired, StateAuthRequired:
		return "waiting", TaskText(t), nil
	}
	return "running", "", nil
}

// Update continues the task's conversation with text (a new task).
func (r RemoteTasks) Update(ctx context.Context, id, text string) (string, error) {
	t, err := r.C.Get(ctx, id)
	if err != nil {
		return "", err
	}
	nt, err := r.C.Send(ctx, id+"/"+fmt.Sprint(len(t.History)), t.ContextID, text, false)
	return nt.ID, err
}

// Cancel cancels the task.
func (r RemoteTasks) Cancel(ctx context.Context, id string) error {
	_, err := r.C.Cancel(ctx, id)
	return err
}
