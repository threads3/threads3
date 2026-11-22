package otel

import (
	"context"
	"net/http"
	"strings"
)

// ContextWithParent puts the agent spans started under ctx (library mode,
// Middleware) into the caller's trace: they become children of the span
// named by traceparent, a W3C Trace Context header
// ("00-<32 hex trace id>-<16 hex span id>-<flags>"). With the OpenTelemetry
// SDK in the same process:
//
//	sc := trace.SpanContextFromContext(ctx)
//	ctx = otel.ContextWithParent(ctx, "00-"+sc.TraceID().String()+"-"+sc.SpanID().String()+"-01")
//
// A malformed header leaves ctx unchanged.
func ContextWithParent(ctx context.Context, traceparent string) context.Context {
	if sc, ok := parseTraceparent(traceparent); ok {
		return context.WithValue(ctx, spanCtxKey{}, sc)
	}
	return ctx
}

// TraceParent is the W3C traceparent of the span ctx runs under — inside
// a traced tool call, that call's span — for requests the tool makes to
// other services; "" outside a trace.
func TraceParent(ctx context.Context) string {
	sc, ok := ctx.Value(spanCtxKey{}).(spanCtx)
	if !ok {
		return ""
	}
	return "00-" + sc.trace + "-" + sc.span + "-01"
}

// Propagate is HTTP middleware joining each request's traceparent header
// (ContextWithParent), so agents invoked by the handler trace under the
// caller.
func Propagate(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if tp := r.Header.Get("traceparent"); tp != "" {
			r = r.WithContext(ContextWithParent(r.Context(), tp))
		}
		next.ServeHTTP(w, r)
	})
}

// parseTraceparent accepts version 00 headers (and later versions' first
// four fields, as the specification asks), rejecting all-zero ids.
func parseTraceparent(h string) (spanCtx, bool) {
	parts := strings.Split(strings.TrimSpace(h), "-")
	if len(parts) < 4 || len(parts[0]) != 2 || parts[0] == "ff" || (parts[0] == "00" && len(parts) != 4) {
		return spanCtx{}, false
	}
	trace, span, flags := strings.ToLower(parts[1]), strings.ToLower(parts[2]), parts[3]
	if !lowerHex(parts[0]) || len(trace) != 32 || len(span) != 16 || len(flags) != 2 || !lowerHex(trace) || !lowerHex(span) || !lowerHex(strings.ToLower(flags)) ||
		strings.Trim(trace, "0") == "" || strings.Trim(span, "0") == "" {
		return spanCtx{}, false
	}
	return spanCtx{trace: trace, span: span}, true
}

func lowerHex(s string) bool {
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return s != ""
}
