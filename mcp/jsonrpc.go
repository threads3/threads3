// Package mcp implements a stdlib-only, dual-era Model Context Protocol
// client: the modern per-request-metadata revision (2026-07-28) and the
// legacy initialize-handshake revision (2025-11-25), over stdio and
// Streamable HTTP transports. Implemented from the specification at
// https://modelcontextprotocol.io/specification/2026-07-28/.
package mcp

import (
	"encoding/json"
	"fmt"
)

// Protocol revisions this client speaks.
const (
	ProtoModern = "2026-07-28" // per-request _meta, no handshake
	ProtoLegacy = "2025-11-25" // initialize + notifications/initialized
)

// Era identifies which protocol family the server speaks.
type Era string

const (
	EraModern Era = "modern"
	EraLegacy Era = "legacy"
)

// Reserved _meta keys carried on every modern request (per the 2026-07-28
// schema's RequestMetaObject).
const (
	MetaProtocolVersion = "io.modelcontextprotocol/protocolVersion"
	MetaClientInfo      = "io.modelcontextprotocol/clientInfo"
	MetaClientCaps      = "io.modelcontextprotocol/clientCapabilities"
	MetaServerInfo      = "io.modelcontextprotocol/serverInfo"
)

// Protocol-defined error codes (2026-07-28 reserved sub-range).
const (
	errHeaderMismatch      = -32020
	errMissingCapability   = -32021
	errUnsupportedProtocol = -32022
)

type rpcRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      uint64 `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

type rpcNotification struct {
	JSONRPC string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

// rpcMessage is the wire-level response or notification envelope.
type rpcMessage struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

// rpcError is a JSON-RPC error object.
type rpcError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *rpcError) Error() string {
	return fmt.Sprintf("mcp rpc error %d: %s", e.Code, e.Message)
}

// supportedVersions extracts the "supported" version list from an
// UnsupportedProtocolVersion error's data, when present.
func (e *rpcError) supportedVersions() []string {
	var d struct {
		Supported []string `json:"supported"`
	}
	if e.Data != nil {
		json.Unmarshal(e.Data, &d)
	}
	return d.Supported
}

// isModernError reports whether code is a protocol-defined error only a
// modern-era server can emit (per the era-detection rules).
func isModernError(code int) bool {
	switch code {
	case errHeaderMismatch, errMissingCapability, errUnsupportedProtocol:
		return true
	}
	return false
}
