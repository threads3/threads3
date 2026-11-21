package prebuilt

import (
	"context"
	"log/slog"
	"time"

	"github.com/threads3/threads3/agentkit"
	"github.com/threads3/threads3/internal/clip"
	"github.com/threads3/threads3/schema"
	"github.com/threads3/threads3/tool"
)

// LoggingConfig configures the Logging middleware.
type LoggingConfig struct {
	// Logger receives structured log entries (default: slog.Default()).
	Logger *slog.Logger
	// Level is the log level for successful calls (default: slog.LevelInfo).
	Level slog.Level
	// LogArgs includes truncated tool arguments in tool_call logs (off by
	// default to avoid logging sensitive user data).
	LogArgs bool
}

type loggingMW struct {
	log     *slog.Logger
	level   slog.Level
	logArgs bool
}

// Logging records structured slog entries for every model and tool call
// (provider, model, tokens, tool name, duration, error). Secrets and raw
// prompts are never logged.
func Logging(cfg LoggingConfig) agentkit.Middleware {
	l := cfg.Logger
	if l == nil {
		l = slog.Default()
	}
	return loggingMW{log: l, level: cfg.Level, logArgs: cfg.LogArgs}
}

func (loggingMW) Name() string { return "logging" }

func (m loggingMW) WrapModelCall(ctx context.Context, req *agentkit.ModelRequest, next agentkit.ModelHandler) (*agentkit.ModelResponse, error) {
	start := time.Now()
	resp, err := next(ctx, req)
	info := req.Model.Info()
	attrs := []slog.Attr{
		slog.String("provider", info.Provider),
		slog.String("model", info.Model),
		slog.Int("messages", len(req.Messages)),
		slog.Int("tools", len(req.Tools)),
		slog.Int64("duration_ms", time.Since(start).Milliseconds()),
	}
	if req.Runtime != nil {
		if req.Runtime.Agent != "" {
			attrs = append(attrs, slog.String("agent", req.Runtime.Agent))
		}
		if req.Runtime.Thread != "" {
			attrs = append(attrs, slog.String("thread", req.Runtime.Thread))
		}
	}
	if err != nil {
		attrs = append(attrs, slog.String("error", err.Error()))
		m.log.LogAttrs(ctx, slog.LevelError, "agentkit.model_call", attrs...)
		return resp, err
	}
	if resp != nil && resp.Message != nil {
		var calls int
		for _, b := range resp.Message.Content {
			if b.Type == schema.BlockToolUse {
				calls++
			}
		}
		attrs = append(attrs,
			slog.String("stop_reason", resp.Message.StopReason),
			slog.Int("tool_calls", calls),
		)
		if u := resp.Message.Usage; u != nil && u.Known {
			attrs = append(attrs,
				slog.Int64("input_tokens", u.InputTokens),
				slog.Int64("output_tokens", u.OutputTokens),
			)
		}
	}
	m.log.LogAttrs(ctx, m.level, "agentkit.model_call", attrs...)
	return resp, nil
}

func (m loggingMW) WrapToolCall(ctx context.Context, call *agentkit.ToolCall, next agentkit.ToolHandler) (tool.Result, error) {
	start := time.Now()
	res, err := next(ctx, call)
	attrs := []slog.Attr{
		slog.String("tool", call.Name),
		slog.String("call_id", call.ID),
		slog.Int64("duration_ms", time.Since(start).Milliseconds()),
		slog.Bool("is_error", res.IsError),
	}
	if call.Runtime != nil {
		if call.Runtime.Agent != "" {
			attrs = append(attrs, slog.String("agent", call.Runtime.Agent))
		}
		if call.Runtime.Thread != "" {
			attrs = append(attrs, slog.String("thread", call.Runtime.Thread))
		}
	}
	if m.logArgs {
		attrs = append(attrs, slog.String("args", clip.Runes(string(call.Input), 256)))
	}
	if err != nil {
		attrs = append(attrs, slog.String("error", err.Error()))
		m.log.LogAttrs(ctx, slog.LevelError, "agentkit.tool_call", attrs...)
		return res, err
	}
	m.log.LogAttrs(ctx, m.level, "agentkit.tool_call", attrs...)
	return res, nil
}
