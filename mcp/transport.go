package mcp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"regexp"

	fwversion "github.com/threads3/framework/version"
)

// transport is one live connection to one MCP server process or origin.
// Implementations apply the negotiated era/version to outbound messages:
// modern calls carry the required _meta keys, legacy calls do not.
type transport interface {
	// call sends a JSON-RPC request. A nil *rpcError and nil error
	// indicate a successful result; rerr is a protocol-level error
	// object returned by the server; err is a transport failure.
	call(ctx context.Context, method string, params map[string]any) (json.RawMessage, *rpcError, error)
	// notify sends a JSON-RPC notification.
	notify(ctx context.Context, method string, params map[string]any) error
	// close releases the connection (kills the subprocess for stdio).
	close() error
	// alive reports whether the connection can still serve calls:
	// for stdio it checks process liveness / readLoop health; HTTP is
	// stateless so it is always alive.
	alive() bool
}

// conn is a negotiated, ready-to-use transport.
type conn struct {
	era     Era
	version string
	tr      transport
	// wait closes when a stdio subprocess exits; nil for HTTP.
	wait    <-chan struct{}
	waitErr func() error
}

func modernMeta(version string) map[string]any {
	return map[string]any{
		MetaProtocolVersion: version,
		MetaClientInfo: map[string]string{
			"name":    ClientName,
			"version": fwversion.Version,
		},
		// No sampling, elicitation or roots: an empty capabilities set.
		MetaClientCaps: map[string]any{},
	}
}

// withMeta returns a copy of params carrying the modern _meta object.
func withMeta(version string, params map[string]any) map[string]any {
	out := make(map[string]any, len(params)+1)
	for k, v := range params {
		out[k] = v
	}
	out["_meta"] = modernMeta(version)
	return out
}

// chooseModernVersion picks a mutually supported modern revision from a
// server's supportedVersions list. Version identifiers are date-sorted
// strings; anything >= ProtoModern belongs to the modern family we speak
// (the per-request metadata model makes newer revisions wire-compatible
// for the subset this client uses).
func chooseModernVersion(supported []string) string {
	best := ""
	for _, v := range supported {
		if v >= ProtoModern && v > best {
			best = v
		}
	}
	return best
}

// cancelledParams builds a notifications/cancelled parameter object.
func cancelledParams(id uint64, reason string) map[string]any {
	return map[string]any{"requestId": id, "reason": reason}
}

// --- x-mcp-header support (2026-07-28 Streamable HTTP, REQUIRED) ---

var headerNameRe = regexp.MustCompile(`^[!#$%&'*+.^_` + "`" + `|~0-9A-Za-z-]+$`)

// sentinelB64 is the prefix marking a base64-encoded header value.
const sentinelB64 = "=?base64?"

// HeaderParam maps a tool input field to an HTTP header name.
type HeaderParam struct {
	Arg    string
	Header string
}

// primitiveTypes are the x-mcp-header-compatible JSON Schema types.
var primitiveTypes = map[string]bool{
	"integer": true, "number": true, "string": true, "boolean": true,
}

// extractHeaderParams walks a JSON inputSchema collecting x-mcp-header
// annotations and validating the spec constraints: the annotation may
// only appear on fields declared under "properties", the annotated field
// must have a primitive type, and the header name must be a valid RFC
// 9110 token. It returns an error when the definition violates the
// schema, in which case the tool must be rejected.
func extractHeaderParams(schema json.RawMessage) ([]HeaderParam, error) {
	var out []HeaderParam
	var lastPropName string
	var walk func(node any, inProps bool) error
	walk = func(node any, inProps bool) error {
		m, ok := node.(map[string]any)
		if !ok {
			return nil
		}
		if raw, has := m["x-mcp-header"]; has {
			if !inProps {
				return fmt.Errorf("x-mcp-header outside properties")
			}
			hdr, _ := raw.(string)
			if !headerNameRe.MatchString(hdr) {
				return fmt.Errorf("x-mcp-header value %q is not a valid header name", hdr)
			}
			typ, _ := m["type"].(string)
			if !primitiveTypes[typ] {
				return fmt.Errorf("x-mcp-header field has non-primitive type %q", typ)
			}
			out = append(out, HeaderParam{Arg: lastPropName, Header: hdr})
		}
		for k, v := range m {
			if k == "properties" {
				if pm, ok := v.(map[string]any); ok {
					for name, sub := range pm {
						lastPropName = name
						if err := walk(sub, true); err != nil {
							return err
						}
					}
					continue
				}
			}
			if err := walk(v, false); err != nil {
				return err
			}
		}
		return nil
	}
	var root any
	if len(schema) == 0 {
		return nil, nil
	}
	if err := json.Unmarshal(schema, &root); err != nil {
		return nil, fmt.Errorf("inputSchema is not valid JSON")
	}
	if err := walk(root, false); err != nil {
		return nil, err
	}
	return out, nil
}

// encodeMCPParam renders an argument value for an Mcp-Param-* header:
// literal when the rendered value is a safe ASCII HTTP field value that
// does not start with the sentinel, base64 form otherwise.
func encodeMCPParam(v any) (string, error) {
	var s string
	switch t := v.(type) {
	case string:
		s = t
	case bool:
		if t {
			s = "true"
		} else {
			s = "false"
		}
	case float64:
		s = fmt.Sprintf("%v", t)
	case json.Number:
		s = t.String()
	default:
		return "", fmt.Errorf("x-mcp-header argument has non-primitive JSON type")
	}
	safe := s != "" && !hasSentinelPrefix(s)
	if safe {
		for _, r := range s {
			if r < 0x20 || r > 0x7E {
				safe = false
				break
			}
		}
	}
	if safe {
		return s, nil
	}
	return sentinelB64 + base64.StdEncoding.EncodeToString([]byte(s)), nil
}

func hasSentinelPrefix(s string) bool {
	return len(s) >= len(sentinelB64) && s[:len(sentinelB64)] == sentinelB64
}
