// Package ext is threads3's extension system: every capability an agent
// is assembled from — tools, middleware, model providers, prompt sections,
// host commands and event types — can be contributed by an Extension, and
// every contribution is an effect that unwinds when its extension unloads.
//
// A Host holds the loaded extensions. Load registers a batch atomically (a
// failing Register rolls the whole batch back), ordered by the optional
// Requirer dependencies; Unload reverses one extension's registrations and
// refuses while another loaded extension requires it.
//
//	h := ext.NewHost()
//	if err := h.Load(audit, search); err != nil { ... }
//	a, err := deep.New(m, deep.WithExtensions(h))
//
// Events come in three domains (EventSpec.Domain): session events are
// durable facts appended to a thread's session log (SessionEvent), agent
// events observe or intercept work in flight (model/before, model/after)
// and capability events attach policy to a seam (tool/before, tool/after).
// Handlers are looked up when an event fires, so subscribing or unloading
// changes behaviour of already-built agents; tools, middleware and prompts
// are captured when an agent is built (rebuild after Host.Version changes).
//
// Profiles compose extensions declaratively: Define registers a factory
// under a "use" name, a Layer (YAML) lists rows {id, use, enabled, config},
// Compose applies layers in order (a row with a known id replaces that
// row's use/enabled/config, a new id inserts a row) and Boot builds and
// loads the result. Rows may additionally carry ed25519 signatures
// and capability grants verified by BuildTrusted/BootTrusted; for in-process
// extensions those grants are admission and audit metadata, not isolation.
package ext
