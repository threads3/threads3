package model

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/threads3/threads3/schema"
)

const replayTapeDir = ".threads3-model-tapes"
const replayGenerationPrefix = "gen-"
const replayTapeFile = "tape.jsonl"

type tapeHeader struct {
	Type         string       `json:"type"`
	Info         Info         `json:"info"`
	Capabilities Capabilities `json:"capabilities"`
}

const replayTapeHeaderType = "threads3-model-tape"

type tapeEvent struct {
	Type       string          `json:"type"`
	Index      int             `json:"index,omitempty"`
	Delta      string          `json:"delta,omitempty"`
	ToolCallID string          `json:"tool_call_id,omitempty"`
	ToolName   string          `json:"tool_name,omitempty"`
	Message    *schema.Message `json:"message,omitempty"`
}

type tapeEntry struct {
	Request        json.RawMessage `json:"request"`
	Events         []tapeEvent     `json:"events,omitempty"`
	Message        *schema.Message `json:"message,omitempty"`
	Error          string          `json:"error,omitempty"`
	ErrorCode      string          `json:"error_code,omitempty"`
	StartError     string          `json:"start_error,omitempty"`
	StartErrorCode string          `json:"start_error_code,omitempty"`
	HTTP           []Attempt       `json:"http,omitempty"`
}

// Record wraps m and records every completed model invocation in dir. The
// tape contains the canonical threads3 model request and event stream for
// portable replay, plus raw provider HTTP attempts captured through
// CaptureDo with credentials stripped. A torn or failed stream is recorded
// with its error. Record starts a fresh generation when dir already exists;
// older generations are retained so an interrupted reset cannot destroy them.
func Record(m Model, dir string) (Model, error) {
	if m == nil {
		return nil, errors.New("model: Record nil model")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	tapeDir := filepath.Join(dir, replayTapeDir)
	if err := os.MkdirAll(tapeDir, 0o700); err != nil {
		return nil, err
	}
	header, err := json.Marshal(tapeHeader{Type: replayTapeHeaderType, Info: m.Info(), Capabilities: m.Capabilities()})
	if err != nil {
		return nil, err
	}
	generation, err := nextTapeGeneration(tapeDir)
	if err != nil {
		return nil, err
	}
	for {
		generationDir := filepath.Join(tapeDir, fmt.Sprintf("%s%020d", replayGenerationPrefix, generation))
		if err := os.Mkdir(generationDir, 0o700); err != nil {
			if errors.Is(err, os.ErrExist) {
				generation++
				continue
			}
			return nil, err
		}
		tapePath := filepath.Join(generationDir, replayTapeFile)
		tmpPath := tapePath + ".tmp"
		if err := writeWholeFile(tmpPath, append(header, '\n')); err != nil {
			return nil, err
		}
		if err := os.Rename(tmpPath, tapePath); err != nil {
			_ = os.Remove(tmpPath)
			return nil, err
		}
		return &recordingModel{model: m, path: tapePath, tapeRoot: tapeDir}, nil
	}
}

func writeWholeFile(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	return err
}

type recordingModel struct {
	model    Model
	path     string
	tapeRoot string
	mu       sync.Mutex
}

func (m *recordingModel) Info() Info                 { return m.model.Info() }
func (m *recordingModel) Capabilities() Capabilities { return m.model.Capabilities() }

func (m *recordingModel) Stream(ctx context.Context, req *Request) (Stream, error) {
	capture := &Capture{}
	ctx = WithCapture(ctx, capture)
	canonical, err := canonicalModelRequest(req)
	if err != nil {
		return nil, err
	}
	stream, err := m.model.Stream(ctx, req)
	if err != nil {
		entry := tapeEntry{Request: canonical, StartError: err.Error(), StartErrorCode: recordedSchemaCode(err), HTTP: capture.Attempts()}
		if writeErr := m.append(entry); writeErr != nil {
			return nil, errors.Join(err, writeErr)
		}
		return nil, err
	}
	return &recordingStream{stream: stream, owner: m, capture: capture, request: canonical}, nil
}

func canonicalModelRequest(req *Request) (json.RawMessage, error) {
	if req == nil {
		return nil, errors.New("model: nil request")
	}
	normalized := *req
	normalized.Messages = make([]schema.Message, len(req.Messages))
	for i, msg := range req.Messages {
		msg.ID = ""
		msg.CreatedAt = time.Time{}
		normalized.Messages[i] = msg
	}
	raw, err := json.Marshal(&normalized)
	if err != nil {
		return nil, err
	}
	// json.RawMessage fields otherwise retain provider formatting. Round-trip
	// through decoding/json with UseNumber so replay equality is semantic JSON
	// equality rather than whitespace or object-key ordering.
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	canonical, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return canonical, nil
}

func recordedSchemaCode(err error) string {
	var se *schema.Error
	if errors.As(err, &se) {
		return string(se.Code)
	}
	return ""
}

type recordingStream struct {
	stream  Stream
	owner   *recordingModel
	capture *Capture
	request json.RawMessage
	message *schema.Message
	events  []StreamEvent
	done    bool
	err     string
	errCode string
}

func (s *recordingStream) Recv() (StreamEvent, error) {
	ev, err := s.stream.Recv()
	if err == nil {
		s.events = append(s.events, cloneStreamEvent(ev))
	}
	if ev.Type == EventMessageDone && ev.Message != nil {
		cp := *ev.Message
		cp.Content = append([]schema.Block(nil), ev.Message.Content...)
		s.message = &cp
		// The final model message is authoritative, so persist the tape entry
		// before exposing it. A recording that cannot be written must fail the
		// evaluation instead of silently losing the invocation.
		if writeErr := s.finish("", ""); writeErr != nil {
			return StreamEvent{}, writeErr
		}
	}
	if err != nil {
		if errors.Is(err, io.EOF) {
			_ = s.finish("", "")
		} else {
			_ = s.finish(err.Error(), recordedSchemaCode(err))
		}
	}
	return ev, err
}

func (s *recordingStream) Close() error {
	err := s.stream.Close()
	if err != nil && s.err == "" {
		_ = s.finish(err.Error(), recordedSchemaCode(err))
	} else {
		_ = s.finish("", "")
	}
	return err
}

func (s *recordingStream) finish(errText, errCode string) error {
	if s.done {
		return nil
	}
	s.done = true
	if errText != "" {
		s.err = errText
		s.errCode = errCode
	}
	entry := tapeEntry{Request: append(json.RawMessage(nil), s.request...), Events: tapeEvents(s.events), Message: s.message, Error: s.err, ErrorCode: s.errCode, HTTP: s.capture.Attempts()}
	raw, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("model: encode recording: %w", err)
	}
	return s.owner.writeTapeLine(raw)
}

func (m *recordingModel) append(entry tapeEntry) error {
	raw, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("model: encode recording: %w", err)
	}
	return m.writeTapeLine(raw)
}

func (m *recordingModel) writeTapeLine(raw []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	latest, err := latestTapeFile(m.tapeRoot)
	if err != nil {
		return fmt.Errorf("model: find recording tape: %w", err)
	}
	if latest != m.path {
		return errors.New("model: recording tape superseded")
	}
	f, err := os.OpenFile(m.path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("model: open recording tape: %w", err)
	}
	_, err = f.Write(append(raw, '\n'))
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return fmt.Errorf("model: write recording tape: %w", err)
	}
	return nil
}

// Replay loads a tape written by Record. Requests must match the recorded
// canonical model requests; the first unused matching entry is replayed.
// Replaying consumes entries so repeated identical requests replay in order.
func Replay(dir string) (Model, error) {
	tapePath, err := latestTapeFile(filepath.Join(dir, replayTapeDir))
	if err != nil {
		return nil, err
	}
	tapeRaw, err := os.ReadFile(tapePath)
	if err != nil {
		return nil, err
	}
	lines := make([]string, 0)
	for _, line := range strings.Split(string(tapeRaw), "\n") {
		if strings.TrimSpace(line) != "" {
			lines = append(lines, line)
		}
	}
	if len(lines) == 0 {
		return nil, errors.New("model: replay tape is empty")
	}
	var header tapeHeader
	if err := json.Unmarshal([]byte(lines[0]), &header); err != nil {
		return nil, fmt.Errorf("model: replay tape header: %w", err)
	}
	if header.Type != replayTapeHeaderType {
		return nil, errors.New("model: replay tape header is invalid")
	}
	var entries []*tapeEntry
	for i, line := range lines[1:] {
		var entry tapeEntry
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			return nil, fmt.Errorf("model: replay tape line %d: %w", i+2, err)
		}
		entries = append(entries, &entry)
	}
	if len(entries) == 0 {
		return nil, errors.New("model: replay tape has no invocations")
	}
	return &replayModel{meta: header, entries: entries}, nil
}

func latestTapeFile(dir string) (string, error) {
	items, err := os.ReadDir(dir)
	if err != nil {
		return "", err
	}
	generations := make([]string, 0)
	for _, item := range items {
		if item.IsDir() && tapeGenerationName(item.Name()) {
			generations = append(generations, item.Name())
		}
	}
	slices.Sort(generations)
	for i := len(generations) - 1; i >= 0; i-- {
		path := filepath.Join(dir, generations[i], replayTapeFile)
		st, err := os.Stat(path)
		if err == nil {
			if st.IsDir() {
				return "", fmt.Errorf("model: replay tape %s is a directory", path)
			}
			return path, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
	}
	return "", errors.New("model: replay tape not found")
}

func nextTapeGeneration(dir string) (int64, error) {
	items, err := os.ReadDir(dir)
	if err != nil {
		return 0, err
	}
	var max int64
	for _, item := range items {
		if !item.IsDir() || !tapeGenerationName(item.Name()) {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimPrefix(item.Name(), replayGenerationPrefix), 10, 64)
		if err == nil && n > max {
			max = n
		}
	}
	return max + 1, nil
}

func tapeGenerationName(name string) bool {
	if !strings.HasPrefix(name, replayGenerationPrefix) || len(name) != len(replayGenerationPrefix)+20 {
		return false
	}
	for _, r := range strings.TrimPrefix(name, replayGenerationPrefix) {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

type replayModel struct {
	meta    tapeHeader
	mu      sync.Mutex
	entries []*tapeEntry
	used    []bool
}

func (m *replayModel) Info() Info                 { return m.meta.Info }
func (m *replayModel) Capabilities() Capabilities { return m.meta.Capabilities }

func (m *replayModel) Stream(_ context.Context, req *Request) (Stream, error) {
	canonical, err := canonicalModelRequest(req)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	if m.used == nil {
		m.used = make([]bool, len(m.entries))
	}
	idx := -1
	for i, entry := range m.entries {
		if !m.used[i] && string(entry.Request) == string(canonical) {
			idx = i
			break
		}
	}
	if idx < 0 {
		want := ""
		for i, entry := range m.entries {
			if !m.used[i] {
				want = string(entry.Request)
				break
			}
		}
		m.mu.Unlock()
		return nil, fmt.Errorf("model: replay request mismatch\nwant: %s\ngot:  %s", clipReplayDiff(want), clipReplayDiff(string(canonical)))
	}
	m.used[idx] = true
	entry := m.entries[idx]
	m.mu.Unlock()
	if entry.StartError != "" {
		return nil, recordedError(entry.StartError, entry.StartErrorCode)
	}
	events := streamEvents(entry.Events)
	if len(events) == 0 && entry.Message != nil {
		events = append(events, StreamEvent{Type: EventMessageDone, Message: entry.Message})
	}
	return &replayStream{events: events, err: entry.Error, errCode: entry.ErrorCode}, nil
}

func tapeEvents(in []StreamEvent) []tapeEvent {
	out := make([]tapeEvent, len(in))
	for i, ev := range in {
		out[i] = tapeEvent{Type: ev.Type, Index: ev.Index, Delta: ev.Delta, ToolCallID: ev.ToolCallID, ToolName: ev.ToolName, Message: ev.Message}
	}
	return out
}

func streamEvents(in []tapeEvent) []StreamEvent {
	out := make([]StreamEvent, len(in))
	for i, ev := range in {
		out[i] = StreamEvent{Type: ev.Type, Index: ev.Index, Delta: ev.Delta, ToolCallID: ev.ToolCallID, ToolName: ev.ToolName, Message: ev.Message}
	}
	return out
}

func clipReplayDiff(s string) string {
	if len(s) > 2000 {
		return s[:2000] + "…"
	}
	return s
}

type replayStream struct {
	events  []StreamEvent
	err     string
	errCode string
}

func recordedError(text, code string) error {
	if code == "" {
		return errors.New("model: recorded stream error: " + text)
	}
	msg := strings.TrimPrefix(text, code+": ")
	return schema.Errorf(schema.Code(code), "model: recorded stream error: %s", msg)
}

func (s *replayStream) Recv() (StreamEvent, error) {
	if len(s.events) != 0 {
		ev := cloneStreamEvent(s.events[0])
		s.events = s.events[1:]
		return ev, nil
	}
	if s.err != "" {
		err := recordedError(s.err, s.errCode)
		s.err = ""
		s.errCode = ""
		return StreamEvent{}, err
	}
	return StreamEvent{}, io.EOF
}

func (s *replayStream) Close() error {
	s.events = nil
	s.err = ""
	s.errCode = ""
	return nil
}

func cloneStreamEvent(ev StreamEvent) StreamEvent {
	if ev.Message != nil {
		cp := *ev.Message
		cp.Content = append([]schema.Block(nil), ev.Message.Content...)
		ev.Message = &cp
	}
	return ev
}
