package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"sync"
	"time"
)

// stdioTransport is one MCP server subprocess speaking newline-delimited
// JSON-RPC on stdin/stdout. stderr is drained separately by the caller
// (into the server log file); the protocol forbids non-protocol bytes on
// stdout, so any undecodable stdout line is treated as a fatal transport
// error.
type stdioTransport struct {
	cmd   *exec.Cmd
	stdin io.WriteCloser
	era   Era
	// version is the negotiated protocol revision for _meta.
	version string

	mu      sync.Mutex
	nextID  uint64
	pending map[uint64]chan rpcOutcome
	closed  chan struct{}
	closeMu sync.Once
	readErr error

	done    chan struct{} // closed when the process exits
	waitErr error         // valid once done is closed
}

type rpcOutcome struct {
	result json.RawMessage
	rerr   *rpcError
	terr   error
}

// startStdioProcess spawns the command and returns the transport before
// any protocol negotiation (detection happens at the conn level).
func startStdioProcess(ctx context.Context, command string, args []string, env []string, stderrW io.Writer) (*stdioTransport, error) {
	cmd := exec.Command(command, args...)
	cmd.Env = env
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	cmd.Stderr = stderrW
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	t := &stdioTransport{
		cmd:     cmd,
		stdin:   stdin,
		pending: map[uint64]chan rpcOutcome{},
		closed:  make(chan struct{}),
		done:    make(chan struct{}),
	}
	go t.readLoop(stdout)
	go func() {
		t.waitErr = cmd.Wait()
		close(t.done)
	}()
	return t, nil
}

// readLoop demultiplexes stdout: responses go to pending callers by id;
// server-initiated notifications/requests are dropped (list-changed
// notifications are handled at the conn layer via onNotify).
func (t *stdioTransport) readLoop(stdout io.Reader) {
	br := bufio.NewReaderSize(stdout, 1<<20)
	for {
		line, err := br.ReadBytes('\n')
		if len(line) > 0 {
			t.dispatch(line)
		}
		if err != nil {
			t.fail(fmt.Errorf("mcp stdio read: %w", err))
			return
		}
	}
}

func (t *stdioTransport) dispatch(line []byte) {
	var msg rpcMessage
	if err := json.Unmarshal(line, &msg); err != nil {
		// stdout may only carry protocol frames; anything else kills
		// the connection per the spec.
		t.fail(fmt.Errorf("mcp stdio: non-JSON-RPC output on stdout"))
		return
	}
	if msg.Method != "" || len(msg.ID) == 0 {
		// Notification or server-initiated request: no sampling /
		// elicitation / roots are advertised, so these are logged
		// and dropped. (notifications/tools/list_changed and friends
		// may arrive; tools are fixed at connect time.)
		return
	}
	var id uint64
	if err := json.Unmarshal(msg.ID, &id); err != nil {
		return
	}
	t.mu.Lock()
	ch, ok := t.pending[id]
	delete(t.pending, id)
	t.mu.Unlock()
	if ok {
		ch <- rpcOutcome{result: msg.Result, rerr: msg.Error}
	}
}

// fail tears the connection down: all pending callers get a transport
// error once.
func (t *stdioTransport) fail(err error) {
	t.closeMu.Do(func() {
		t.readErr = err
		close(t.closed)
		t.mu.Lock()
		for id, ch := range t.pending {
			ch <- rpcOutcome{terr: err}
			delete(t.pending, id)
		}
		t.mu.Unlock()
	})
}

func (t *stdioTransport) write(msg any) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.readErr != nil {
		return t.readErr
	}
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	if _, err := t.stdin.Write(append(data, '\n')); err != nil {
		return err
	}
	return nil
}

func (t *stdioTransport) call(ctx context.Context, method string, params map[string]any) (json.RawMessage, *rpcError, error) {
	t.mu.Lock()
	if t.readErr != nil {
		t.mu.Unlock()
		return nil, nil, t.readErr
	}
	t.nextID++
	id := t.nextID
	ch := make(chan rpcOutcome, 1)
	t.pending[id] = ch
	t.mu.Unlock()

	if t.era == EraModern {
		params = withMeta(t.version, params)
	}
	if err := t.write(rpcRequest{JSONRPC: "2.0", ID: id, Method: method, Params: params}); err != nil {
		t.mu.Lock()
		delete(t.pending, id)
		t.mu.Unlock()
		return nil, nil, err
	}
	select {
	case out := <-ch:
		return out.result, out.rerr, out.terr
	case <-ctx.Done():
		t.mu.Lock()
		delete(t.pending, id)
		t.mu.Unlock()
		// Stdio cancellation is notifications/cancelled in both eras.
		bctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = t.notify(bctx, "notifications/cancelled", cancelledParams(id, ctx.Err().Error()))
		return nil, nil, ctx.Err()
	}
}

func (t *stdioTransport) notify(ctx context.Context, method string, params map[string]any) error {
	if t.era == EraModern {
		params = withMeta(t.version, params)
	}
	return t.write(rpcNotification{JSONRPC: "2.0", Method: method, Params: params})
}

func (t *stdioTransport) alive() bool {
	select {
	case <-t.done:
		return false
	default:
	}
	select {
	case <-t.closed:
		return false
	default:
	}
	return true
}

func (t *stdioTransport) close() error {
	t.fail(errors.New("mcp stdio: closed"))
	_ = t.stdin.Close()
	if t.cmd.Process != nil {
		_ = t.cmd.Process.Kill()
	}
	<-t.done
	return nil
}
