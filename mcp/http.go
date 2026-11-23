package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// httpTransport is a Streamable HTTP connection to one MCP origin.
// Modern requests are POST-only with the required MCP-* headers and
// carry _meta; legacy requests follow the initialize/session model:
// the server-assigned MCP-Session-Id is replayed on every request and a
// 404 against it triggers a transparent re-initialize.
type httpTransport struct {
	url    string
	hc     *http.Client
	extra  http.Header // operator-configured headers (secrets live here)
	auth   Authenticator
	era    Era
	origin string

	mu        sync.Mutex
	nextID    uint64
	version   string
	sessionID string
	// headerParams maps tool name -> header extraction rules discovered
	// from inputSchema x-mcp-header annotations.
	headerParams map[string][]HeaderParam
	reinit       func(context.Context) error
	logf         func(string, ...any)
}

var errSessionExpired = fmt.Errorf("mcp http: session expired")

// setToolHeaders records per-tool Mcp-Param-* extraction rules.
func (t *httpTransport) setToolHeaders(name string, hp []HeaderParam) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.headerParams == nil {
		t.headerParams = map[string][]HeaderParam{}
	}
	t.headerParams[name] = hp
}

func (t *httpTransport) buildHeaders(method string, params map[string]any) (http.Header, error) {
	h := make(http.Header, len(t.extra)+8)
	for k, vs := range t.extra {
		for _, v := range vs {
			h.Add(k, v)
		}
	}
	h.Set("Content-Type", "application/json")
	h.Set("Accept", "application/json, text/event-stream")
	t.mu.Lock()
	version, sessionID := t.version, t.sessionID
	t.mu.Unlock()
	if version != "" {
		h.Set("MCP-Protocol-Version", version)
	}
	if sessionID != "" {
		h.Set("Mcp-Session-Id", sessionID)
	}
	if t.era == EraModern {
		h.Set("Mcp-Method", method)
		if method == "tools/call" {
			if name, _ := params["name"].(string); name != "" {
				h.Set("Mcp-Name", name)
			}
			// x-mcp-header annotated arguments ride in Mcp-Param-*
			// headers (the argument itself is also sent normally).
			if args, _ := params["arguments"].(map[string]any); args != nil {
				t.mu.Lock()
				hps := t.headerParams[params["name"].(string)]
				t.mu.Unlock()
				for _, hp := range hps {
					v, ok := args[hp.Arg]
					if !ok {
						continue
					}
					enc, err := encodeMCPParam(v)
					if err != nil {
						return nil, fmt.Errorf("mcp http: %w", err)
					}
					h.Set("Mcp-Param-"+hp.Header, enc)
				}
			}
		}
	}
	return h, nil
}

// post performs one JSON-RPC-over-HTTP exchange and returns the response
// message (result or error object) plus the HTTP status.
func (t *httpTransport) post(ctx context.Context, msg any, method string, params map[string]any) (*rpcMessage, http.Header, int, error) {
	if t.era == EraModern && method != "" {
		params = withMeta(t.version, params)
		switch m := msg.(type) {
		case *rpcRequest:
			m.Params = params
		case *rpcNotification:
			m.Params = params
		}
	}
	body, err := json.Marshal(msg)
	if err != nil {
		return nil, nil, 0, err
	}
	h, err := t.buildHeaders(method, params)
	if err != nil {
		return nil, nil, 0, err
	}
	resp, err := t.do(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.url, bytes.NewReader(body))
		if err == nil {
			req.Header = h.Clone()
		}
		return req, err
	})
	if err != nil {
		return nil, nil, 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusNoContent {
		return nil, resp.Header, resp.StatusCode, nil
	}
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		// A JSON-RPC error object in a 400 body means the server spoke
		// the protocol; surface it so era detection can inspect codes.
		var em rpcMessage
		if json.Unmarshal(raw, &em) == nil && em.Error != nil {
			return &em, resp.Header, resp.StatusCode, nil
		}
		return nil, resp.Header, resp.StatusCode,
			fmt.Errorf("mcp http: POST %s: status %d: %.200s", method, resp.StatusCode, raw)
	}
	ct := resp.Header.Get("Content-Type")
	var msg2 *rpcMessage
	if strings.HasPrefix(ct, "text/event-stream") {
		msg2, err = readSSEResponse(resp.Body, requestID(msg))
	} else {
		var em rpcMessage
		if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<20)).Decode(&em); err != nil {
			return nil, resp.Header, resp.StatusCode, fmt.Errorf("mcp http: decode response: %w", err)
		}
		msg2 = &em
	}
	if err != nil {
		return nil, resp.Header, resp.StatusCode, err
	}
	return msg2, resp.Header, resp.StatusCode, nil
}

// do sends a request built by mk, authorized by t.auth; a 401 the
// authenticator can answer (a refreshed or new token) is sent once more.
func (t *httpTransport) do(ctx context.Context, mk func() (*http.Request, error)) (*http.Response, error) {
	for try := 0; ; try++ {
		req, err := mk()
		if err != nil {
			return nil, err
		}
		if t.auth != nil {
			if err := t.auth.Authorize(ctx, req); err != nil {
				return nil, fmt.Errorf("mcp http: authorize: %w", err)
			}
		}
		resp, err := t.hc.Do(req)
		if err != nil || resp.StatusCode != http.StatusUnauthorized || t.auth == nil || try > 0 || !t.auth.Unauthorized(ctx, resp) {
			return resp, err
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		resp.Body.Close()
	}
}

func requestID(msg any) json.RawMessage {
	if r, ok := msg.(*rpcRequest); ok {
		b, _ := json.Marshal(r.ID)
		return b
	}
	return nil
}

// maxSSEDataBytes bounds the accumulated payload of one SSE event so a
// misbehaving server sending continuous data: lines without a blank-line
// terminator cannot exhaust memory.
const maxSSEDataBytes = 16 << 20

// readSSEResponse scans an SSE event stream for the JSON-RPC response
// whose id matches want. Cancelling the request context closes the body,
// which the spec defines as the HTTP cancellation signal.
func readSSEResponse(r io.Reader, want json.RawMessage) (*rpcMessage, error) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 1<<20), maxSSEDataBytes)
	var data strings.Builder
	flush := func() (*rpcMessage, error) {
		if data.Len() == 0 {
			return nil, nil
		}
		payload := data.String()
		data.Reset()
		var em rpcMessage
		if err := json.Unmarshal([]byte(payload), &em); err != nil {
			return nil, fmt.Errorf("mcp http: bad SSE data: %w", err)
		}
		if em.Method != "" {
			// Server-initiated requests/notifications on the stream:
			// nothing we advertise can legitimately arrive; drop.
			return nil, nil
		}
		if want == nil || bytes.Equal(em.ID, want) {
			return &em, nil
		}
		return nil, nil
	}
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "data:") {
			chunk := strings.TrimPrefix(strings.TrimPrefix(line, "data:"), " ")
			if data.Len()+len(chunk) > maxSSEDataBytes {
				return nil, fmt.Errorf("mcp http: SSE event exceeds %d bytes", maxSSEDataBytes)
			}
			data.WriteString(chunk)
			continue
		}
		if line == "" {
			if m, err := flush(); m != nil || err != nil {
				return m, err
			}
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("mcp http: SSE read: %w", err)
	}
	return nil, fmt.Errorf("mcp http: response stream ended without response")
}

func (t *httpTransport) call(ctx context.Context, method string, params map[string]any) (json.RawMessage, *rpcError, error) {
	t.mu.Lock()
	t.nextID++
	id := t.nextID
	t.mu.Unlock()
	res, rerr, err := t.callOnce(ctx, id, method, params)
	if err != nil && ctx.Err() != nil {
		// Modern cancellation is closing the response stream (done by
		// aborting the request); legacy servers additionally get an
		// explicit CancelledNotification.
		t.cancelNotify(id, ctx.Err().Error())
	}
	if err == errSessionExpired && t.reinit != nil {
		if rerr2 := t.reinit(ctx); rerr2 == nil {
			res, rerr, err = t.callOnce(ctx, id, method, params)
		}
	}
	return res, rerr, err
}

func (t *httpTransport) callOnce(ctx context.Context, id uint64, method string, params map[string]any) (json.RawMessage, *rpcError, error) {
	m, hdr, status, err := t.post(ctx, &rpcRequest{JSONRPC: "2.0", ID: id, Method: method, Params: params}, method, params)
	if err != nil {
		return nil, nil, err
	}
	if sid := hdr.Get("Mcp-Session-Id"); sid != "" {
		t.mu.Lock()
		t.sessionID = sid
		t.mu.Unlock()
	}
	if status == http.StatusNotFound && t.sessionID != "" {
		t.mu.Lock()
		t.sessionID = ""
		t.mu.Unlock()
		return nil, nil, errSessionExpired
	}
	if m == nil {
		return nil, nil, fmt.Errorf("mcp http: empty response (status %d)", status)
	}
	if m.Error != nil {
		return nil, m.Error, nil
	}
	return m.Result, nil, nil
}

func (t *httpTransport) notify(ctx context.Context, method string, params map[string]any) error {
	_, _, status, err := t.post(ctx, &rpcNotification{JSONRPC: "2.0", Method: method, Params: params}, method, params)
	if err != nil {
		return err
	}
	if status != http.StatusAccepted && status != http.StatusOK && status != http.StatusNoContent {
		return fmt.Errorf("mcp http: notification status %d", status)
	}
	return nil
}

func (t *httpTransport) close() error {
	// Legacy sessions SHOULD be ended with HTTP DELETE when supported.
	t.mu.Lock()
	sid := t.sessionID
	t.sessionID = ""
	t.mu.Unlock()
	if sid == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	resp, err := t.do(ctx, func() (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodDelete, t.url, nil)
		if err != nil {
			return nil, err
		}
		for k, vs := range t.extra {
			req.Header[k] = vs
		}
		req.Header.Set("Mcp-Session-Id", sid)
		if t.version != "" {
			req.Header.Set("MCP-Protocol-Version", t.version)
		}
		return req, nil
	})
	if err == nil {
		resp.Body.Close()
	}
	return nil
}

func (t *httpTransport) alive() bool { return true }

// cancelHTTP notifies a legacy HTTP server of cancellation; modern HTTP
// cancellation is just closing the response stream (handled by ctx).
func (t *httpTransport) cancelNotify(id uint64, reason string) {
	if t.era != EraLegacy {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = t.notify(ctx, "notifications/cancelled", map[string]any{"requestId": id, "reason": reason})
}
