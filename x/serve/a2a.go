package serve

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

type a2aPart struct {
	Text      string          `json:"text,omitempty"`
	Data      json.RawMessage `json:"data,omitempty"`
	Raw       string          `json:"raw,omitempty"`
	URL       string          `json:"url,omitempty"`
	Metadata  map[string]any  `json:"metadata,omitempty"`
	Filename  string          `json:"filename,omitempty"`
	MediaType string          `json:"mediaType,omitempty"`
}

type a2aMessage struct {
	MessageID        string         `json:"messageId"`
	ContextID        string         `json:"contextId,omitempty"`
	TaskID           string         `json:"taskId,omitempty"`
	Role             string         `json:"role"`
	Parts            []a2aPart      `json:"parts"`
	Metadata         map[string]any `json:"metadata,omitempty"`
	Extensions       []string       `json:"extensions,omitempty"`
	ReferenceTaskIDs []string       `json:"referenceTaskIds,omitempty"`
}

type a2aSendRequest struct {
	Tenant        string     `json:"tenant,omitempty"`
	Message       a2aMessage `json:"message"`
	Configuration struct {
		AcceptedOutputModes        []string        `json:"acceptedOutputModes,omitempty"`
		TaskPushNotificationConfig json.RawMessage `json:"taskPushNotificationConfig,omitempty"`
		HistoryLength              *int            `json:"historyLength,omitempty"`
		ReturnImmediately          bool            `json:"returnImmediately,omitempty"`
	} `json:"configuration,omitempty"`
	Metadata map[string]any `json:"metadata,omitempty"`
}

type a2aStatus struct {
	State     string      `json:"state"`
	Message   *a2aMessage `json:"message,omitempty"`
	Timestamp string      `json:"timestamp"`
}

type a2aArtifact struct {
	ArtifactID string    `json:"artifactId"`
	Name       string    `json:"name,omitempty"`
	Parts      []a2aPart `json:"parts"`
}

type a2aTask struct {
	ID        string         `json:"id"`
	ContextID string         `json:"contextId"`
	Status    a2aStatus      `json:"status"`
	Artifacts []a2aArtifact  `json:"artifacts,omitempty"`
	History   []a2aMessage   `json:"history,omitempty"`
	Metadata  map[string]any `json:"metadata,omitempty"`
}

type a2aRPCRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

func a2aDecodeParams(raw json.RawMessage, v any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("trailing JSON data")
	}
	return nil
}

var errA2ANonText = errors.New("only text parts are supported")

func a2aTextParts(m a2aMessage) ([]schema.Block, error) {
	if m.Role != "ROLE_USER" {
		return nil, errBadRequest("message role must be ROLE_USER")
	}
	var blocks []schema.Block
	var text string
	for _, p := range m.Parts {
		if len(p.Data) != 0 || p.Raw != "" || p.URL != "" {
			return nil, errA2ANonText
		}
		if p.Text != "" {
			blocks = append(blocks, schema.Block{Type: schema.BlockText, Text: p.Text})
			text += p.Text
		}
	}
	if strings.TrimSpace(text) == "" {
		return nil, errBadRequest("message must contain text")
	}
	return blocks, nil
}

func a2aInput(blocks []schema.Block) []schema.Message {
	return []schema.Message{{Role: schema.RoleUser, Content: blocks}}
}

func a2aState(status string) string {
	switch status {
	case "queued":
		return "TASK_STATE_SUBMITTED"
	case "running":
		return "TASK_STATE_WORKING"
	case "done":
		return "TASK_STATE_COMPLETED"
	case "failed":
		return "TASK_STATE_FAILED"
	case "cancelled":
		return "TASK_STATE_CANCELED"
	case "paused", "outcome_unknown":
		return "TASK_STATE_INPUT_REQUIRED"
	default:
		return "TASK_STATE_WORKING"
	}
}

func (s *Server) a2aTask(run *Run) a2aTask {
	state := a2aState(run.Status)
	if run.Error != "" && state != "TASK_STATE_CANCELED" {
		state = "TASK_STATE_FAILED"
	}
	task := a2aTask{ID: run.ID, ContextID: run.Thread, Status: a2aStatus{State: state, Timestamp: time.Now().UTC().Format(time.RFC3339)}, Metadata: map[string]any{"agent": run.Agent}}
	if run.Result != nil && run.Result.Message != nil && schemaTranscriptText(*run.Result.Message) != "" {
		text := schemaTranscriptText(*run.Result.Message)
		task.Artifacts = []a2aArtifact{{ArtifactID: "artifact-" + run.ID, Name: "response", Parts: []a2aPart{{Text: text, MediaType: "text/plain"}}}}
	}
	return task
}

func (s *Server) a2aThread(ctx context.Context, tenant, user, agentName, contextID, messageID string) (string, error) {
	if contextID != "" {
		return contextID, nil
	}
	sum := sha256.Sum256([]byte(tenant + "\x00" + user + "\x00" + agentName + "\x00" + messageID))
	thread := "a2a-" + hex.EncodeToString(sum[:16])
	if s.cfg.Auth != nil {
		thread = tenant + "/" + user + "/" + thread
	}
	validate := func() (string, error) {
		if _, err := s.threadAgent(ctx, thread, agentName); err != nil {
			return "", err
		}
		return thread, nil
	}
	// Message IDs make this path idempotent, so a client retry commonly finds
	// the deterministic thread already present. Check that case before invoking
	// the host metadata hook: the hook may reserve external binding state and is
	// not required to tolerate being executed again for a retry that must simply
	// return the original context.
	if _, err := s.cfg.Store.Stat(ctx, thread); err == nil {
		return validate()
	} else if !errors.Is(err, log.ErrNotFound) {
		return "", err
	}
	h, err := s.createThread(ctx, agentName, thread, nil)
	if err == nil {
		_ = h.Close()
		return thread, nil
	}
	if !errors.Is(err, log.ErrExists) {
		return "", err
	}
	return validate()
}

func (s *Server) a2aFindThread(ctx context.Context, runID string) string {
	s.mu.Lock()
	if r := s.runs[runID]; r != nil {
		thread := r.task.Thread
		s.mu.Unlock()
		return thread
	}
	s.mu.Unlock()
	if shared, ok := s.cfg.Queue.(RunRecordingQueue); ok {
		if run, err := shared.Run(ctx, runID); err == nil {
			return run.Thread
		}
	}
	return ""
}

func a2aError(id any, code int, msg string) map[string]any {
	return map[string]any{"jsonrpc": "2.0", "id": id, "error": map[string]any{"code": code, "message": msg}}
}

func a2aResult(id, result any) map[string]any {
	return map[string]any{"jsonrpc": "2.0", "id": id, "result": result}
}

func (s *Server) handleA2ACard(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("agent")
	info := AgentInfo{Name: name}
	for _, x := range s.cfg.Agents.Catalog() {
		if x.Name == name {
			info = x
		}
	}
	if _, ok := s.cfg.Agents.registration(name); !ok {
		writeErr(w, errNotFound("agent"))
		return
	}
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	base := scheme + "://" + r.Host + "/v1/a2a/" + url.PathEscape(name) + "/rpc"
	writeJSON(w, 200, map[string]any{
		"name": info.Name, "description": info.Description, "version": info.Version,
		"supportedInterfaces": []map[string]string{{"url": base, "protocolBinding": "JSONRPC", "protocolVersion": "1.0"}},
		"capabilities":        map[string]any{"streaming": true, "pushNotifications": false, "extendedAgentCard": false},
		"defaultInputModes":   []string{"text/plain"}, "defaultOutputModes": []string{"text/plain"},
		"skills": []map[string]any{{"id": name, "name": name, "description": info.Description, "tags": info.Capabilities}},
	})
}

func (s *Server) handleA2ARPC(w http.ResponseWriter, r *http.Request) {
	agentName := r.PathValue("agent")
	var req a2aRPCRequest
	if !decodeResponses(w, r, &req) {
		return
	}
	scope := ScopeWrite
	switch req.Method {
	case "GetTask", "ListTasks", "SubscribeToTask", "GetTaskPushNotificationConfig", "ListTaskPushNotificationConfigs", "GetExtendedAgentCard":
		scope = ScopeRead
	}
	if !s.authorize(w, r, scope) {
		return
	}
	if req.Method == "SendMessage" || req.Method == "SendStreamingMessage" {
		if _, ok := s.cfg.Agents.registration(agentName); !ok {
			writeErr(w, errNotFound("agent"))
			return
		}
	}
	// Task lookup, listing and cancellation are lifecycle operations over rows
	// that were already admitted. They deliberately do not require the agent to
	// remain registered: revoking contradictory remote discovery must close new
	// admission without making operator cancellation or audit of in-flight work
	// impossible. Each handler still authorizes the owning thread and compares
	// the row's agent name before exposing or changing it.
	if v := r.Header.Get("A2A-Version"); v != "1.0" {
		writeJSON(w, 200, a2aError(req.ID, -32009, "A2A version 1.0 is required"))
		return
	}
	if req.JSONRPC != "2.0" {
		writeJSON(w, 200, a2aError(req.ID, -32600, "jsonrpc must be 2.0"))
		return
	}
	switch req.Method {
	case "SendMessage", "SendStreamingMessage":
		s.a2aSend(w, r, req, agentName)
	case "GetTask":
		s.a2aGetTask(w, r, req, agentName)
	case "CancelTask":
		s.a2aCancelTask(w, r, req, agentName)
	case "ListTasks":
		s.a2aListTasks(w, r, req, agentName)
	case "CreateTaskPushNotificationConfig", "GetTaskPushNotificationConfig", "ListTaskPushNotificationConfigs", "DeleteTaskPushNotificationConfig":
		writeJSON(w, 200, a2aError(req.ID, -32003, "push notifications are not supported"))
	case "SubscribeToTask", "GetExtendedAgentCard":
		writeJSON(w, 200, a2aError(req.ID, -32004, "operation is not supported"))
	default:
		writeJSON(w, 200, a2aError(req.ID, -32601, "method not found"))
	}
}

func (s *Server) a2aSend(w http.ResponseWriter, r *http.Request, req a2aRPCRequest, agentName string) {
	var send a2aSendRequest
	if err := a2aDecodeParams(req.Params, &send); err != nil {
		writeJSON(w, 200, a2aError(req.ID, -32602, err.Error()))
		return
	}
	if send.Message.MessageID == "" {
		writeJSON(w, 200, a2aError(req.ID, -32602, "messageId is required"))
		return
	}
	if send.Tenant != "" {
		writeJSON(w, 200, a2aError(req.ID, -32602, "tenant is not used by this agent interface"))
		return
	}
	if len(send.Configuration.TaskPushNotificationConfig) != 0 {
		writeJSON(w, 200, a2aError(req.ID, -32003, "push notifications are not supported"))
		return
	}
	if len(send.Message.Extensions) != 0 || len(send.Message.ReferenceTaskIDs) != 0 {
		writeJSON(w, 200, a2aError(req.ID, -32004, "message extensions and reference tasks are not supported"))
		return
	}
	if send.Configuration.HistoryLength != nil && *send.Configuration.HistoryLength < 0 {
		writeJSON(w, 200, a2aError(req.ID, -32602, "historyLength must be non-negative"))
		return
	}
	if len(send.Configuration.AcceptedOutputModes) != 0 {
		ok := false
		for _, mode := range send.Configuration.AcceptedOutputModes {
			if mode == "text/plain" || mode == "text/*" || mode == "*/*" {
				ok = true
			}
		}
		if !ok {
			writeJSON(w, 200, a2aError(req.ID, -32005, "only text/plain output is supported"))
			return
		}
	}
	blocks, err := a2aTextParts(send.Message)
	if err != nil {
		code := -32602
		if errors.Is(err, errA2ANonText) {
			code = -32005
		}
		writeJSON(w, 200, a2aError(req.ID, code, err.Error()))
		return
	}
	thread := send.Message.ContextID
	if send.Message.TaskID != "" {
		if taskThread := s.a2aFindThread(r.Context(), send.Message.TaskID); taskThread == "" || !s.principalCanThread(r.Context(), r, taskThread) {
			writeJSON(w, 200, a2aError(req.ID, -32001, "task not found"))
			return
		} else if thread != "" && thread != taskThread {
			writeJSON(w, 200, a2aError(req.ID, -32602, "taskId does not belong to contextId"))
			return
		} else {
			writeJSON(w, 200, a2aError(req.ID, -32004, "continuing an existing task is not supported; use contextId for the next turn"))
			return
		}
	}
	if thread != "" && !s.authorizeThreadID(w, r, thread) {
		return
	}
	tenant, user := s.protocolPrincipal(r)
	thread, err = s.a2aThread(r.Context(), tenant, user, agentName, thread, send.Message.MessageID)
	if err != nil {
		writeJSON(w, 200, a2aError(req.ID, -32603, err.Error()))
		return
	}
	if send.Message.ContextID != "" {
		if _, err := s.threadAgent(r.Context(), thread, agentName); err != nil {
			var nf errNotFound
			if !errors.As(err, &nf) && !errors.Is(err, log.ErrNotFound) {
				writeJSON(w, 200, a2aError(req.ID, -32602, err.Error()))
				return
			}
			h, cerr := s.createThread(r.Context(), agentName, thread, nil)
			if cerr != nil && !errors.Is(cerr, log.ErrExists) {
				writeJSON(w, 200, a2aError(req.ID, -32603, cerr.Error()))
				return
			}
			if h != nil {
				_ = h.Close()
			}
			if _, verr := s.threadAgent(r.Context(), thread, agentName); verr != nil {
				writeJSON(w, 200, a2aError(req.ID, -32602, verr.Error()))
				return
			}
		}
	}
	runID, err := s.EnqueueRunFor(r.Context(), tenant, agentName, thread, agent.Input{Key: send.Message.MessageID, Messages: a2aInput(blocks)})
	if err != nil {
		writeJSON(w, 200, a2aError(req.ID, -32603, err.Error()))
		return
	}
	if req.Method == "SendStreamingMessage" {
		s.a2aStreamRun(w, r, req.ID, thread, runID)
		return
	}
	if send.Configuration.ReturnImmediately {
		run, err := s.Run(r.Context(), thread, runID)
		if err != nil {
			writeJSON(w, 200, a2aError(req.ID, -32603, err.Error()))
			return
		}
		writeJSON(w, 200, a2aResult(req.ID, map[string]any{"task": s.a2aTask(run)}))
		return
	}
	run, err := s.WaitRun(r.Context(), runID)
	if err != nil {
		writeJSON(w, 200, a2aError(req.ID, -32603, err.Error()))
		return
	}
	writeJSON(w, 200, a2aResult(req.ID, map[string]any{"task": s.a2aTask(run)}))
}

func (s *Server) a2aStreamRun(w http.ResponseWriter, r *http.Request, rpcID any, thread, runID string) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	last := ""
	write := func(v any) {
		raw, _ := json.Marshal(a2aResult(rpcID, v))
		_, _ = w.Write([]byte("data: " + string(raw) + "\n\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
	}
	for {
		run, err := s.Run(r.Context(), thread, runID)
		if err != nil {
			write(map[string]any{"error": err.Error()})
			return
		}
		task := s.a2aTask(run)
		if last == "" {
			write(map[string]any{"task": task})
			last = task.Status.State
		} else if task.Status.State != last {
			if task.Status.State == "TASK_STATE_COMPLETED" && len(task.Artifacts) != 0 {
				write(map[string]any{"artifactUpdate": map[string]any{"taskId": run.ID, "contextId": thread, "artifact": task.Artifacts[0], "lastChunk": true}})
			}
			write(map[string]any{"statusUpdate": map[string]any{"taskId": run.ID, "contextId": thread, "status": task.Status}})
			last = task.Status.State
		}
		if a2aTerminal(last) {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func a2aTerminal(state string) bool {
	return state == "TASK_STATE_COMPLETED" || state == "TASK_STATE_FAILED" || state == "TASK_STATE_CANCELED" || state == "TASK_STATE_INPUT_REQUIRED"
}

func (s *Server) a2aGetTask(w http.ResponseWriter, r *http.Request, req a2aRPCRequest, agentName string) {
	var p struct {
		Tenant        string `json:"tenant,omitempty"`
		ID            string `json:"id"`
		HistoryLength *int   `json:"historyLength,omitempty"`
	}
	if a2aDecodeParams(req.Params, &p) != nil || p.ID == "" || p.Tenant != "" || p.HistoryLength != nil && *p.HistoryLength < 0 {
		writeJSON(w, 200, a2aError(req.ID, -32602, "valid id and non-negative historyLength are required"))
		return
	}
	thread := s.a2aFindThread(r.Context(), p.ID)
	if thread == "" || !s.principalCanThread(r.Context(), r, thread) {
		writeJSON(w, 200, a2aError(req.ID, -32001, "task not found"))
		return
	}
	run, err := s.Run(r.Context(), thread, p.ID)
	if err != nil || run.Agent != agentName {
		writeJSON(w, 200, a2aError(req.ID, -32001, "task not found"))
		return
	}
	writeJSON(w, 200, a2aResult(req.ID, s.a2aTask(run)))
}

func (s *Server) a2aCancelTask(w http.ResponseWriter, r *http.Request, req a2aRPCRequest, agentName string) {
	var p struct {
		Tenant   string         `json:"tenant,omitempty"`
		ID       string         `json:"id"`
		Metadata map[string]any `json:"metadata,omitempty"`
	}
	if a2aDecodeParams(req.Params, &p) != nil || p.ID == "" || p.Tenant != "" {
		writeJSON(w, 200, a2aError(req.ID, -32602, "id is required"))
		return
	}
	thread := s.a2aFindThread(r.Context(), p.ID)
	if thread == "" || !s.principalCanThread(r.Context(), r, thread) {
		writeJSON(w, 200, a2aError(req.ID, -32001, "task not found"))
		return
	}
	run, err := s.Run(r.Context(), thread, p.ID)
	if err != nil || run.Agent != agentName {
		writeJSON(w, 200, a2aError(req.ID, -32001, "task not found"))
		return
	}
	if terminalRun(run.Status) {
		if run.Status == "cancelled" {
			writeJSON(w, 200, a2aResult(req.ID, s.a2aTask(run)))
			return
		}
		writeJSON(w, 200, a2aError(req.ID, -32002, "task is not cancelable"))
		return
	}
	if err := s.CancelRun(r.Context(), thread, p.ID); err != nil {
		writeJSON(w, 200, a2aError(req.ID, -32603, err.Error()))
		return
	}
	waitCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if done, err := s.WaitRun(waitCtx, p.ID); err == nil {
		run = done
	} else if current, rerr := s.Run(r.Context(), thread, p.ID); rerr == nil {
		run = current
	} else {
		writeJSON(w, 200, a2aError(req.ID, -32603, rerr.Error()))
		return
	}
	writeJSON(w, 200, a2aResult(req.ID, s.a2aTask(run)))
}

func (s *Server) a2aListTasks(w http.ResponseWriter, r *http.Request, req a2aRPCRequest, agentName string) {
	var p struct {
		Tenant               string `json:"tenant,omitempty"`
		ContextID            string `json:"contextId,omitempty"`
		Status               string `json:"status,omitempty"`
		PageSize             *int   `json:"pageSize,omitempty"`
		PageToken            string `json:"pageToken,omitempty"`
		HistoryLength        *int   `json:"historyLength,omitempty"`
		StatusTimestampAfter string `json:"statusTimestampAfter,omitempty"`
		IncludeArtifacts     bool   `json:"includeArtifacts,omitempty"`
	}
	if a2aDecodeParams(req.Params, &p) != nil {
		writeJSON(w, 200, a2aError(req.ID, -32602, "invalid ListTasks params"))
		return
	}
	if p.Tenant != "" || p.PageToken != "" || p.StatusTimestampAfter != "" {
		writeJSON(w, 200, a2aError(req.ID, -32004, "tenant routing, pagination cursors and status timestamp filtering are not supported"))
		return
	}
	if p.HistoryLength != nil && *p.HistoryLength < 0 || p.PageSize != nil && (*p.PageSize < 1 || *p.PageSize > 100) {
		writeJSON(w, 200, a2aError(req.ID, -32602, "historyLength and pageSize are out of range"))
		return
	}
	if p.Status != "" {
		valid := false
		for _, state := range []string{"TASK_STATE_SUBMITTED", "TASK_STATE_WORKING", "TASK_STATE_INPUT_REQUIRED", "TASK_STATE_COMPLETED", "TASK_STATE_FAILED", "TASK_STATE_CANCELED", "TASK_STATE_REJECTED", "TASK_STATE_AUTH_REQUIRED"} {
			if p.Status == state {
				valid = true
			}
		}
		if !valid {
			writeJSON(w, 200, a2aError(req.ID, -32602, "invalid task status"))
			return
		}
	}
	s.mu.Lock()
	ids := append([]string(nil), s.order...)
	s.mu.Unlock()
	out := make([]a2aTask, 0)
	for _, idv := range ids {
		thread := s.a2aFindThread(r.Context(), idv)
		if thread == "" || (p.ContextID != "" && p.ContextID != thread) || !s.principalCanThread(r.Context(), r, thread) {
			continue
		}
		run, err := s.Run(r.Context(), thread, idv)
		if err != nil || run.Agent != agentName {
			continue
		}
		t := s.a2aTask(run)
		if !p.IncludeArtifacts {
			t.Artifacts = nil
		}
		if p.Status != "" && t.Status.State != p.Status {
			continue
		}
		out = append(out, t)
	}
	pageSize := 50
	if p.PageSize != nil {
		pageSize = *p.PageSize
	}
	total := len(out)
	if len(out) > pageSize {
		out = out[:pageSize]
	}
	writeJSON(w, 200, a2aResult(req.ID, map[string]any{"tasks": out, "nextPageToken": "", "pageSize": pageSize, "totalSize": total}))
}
