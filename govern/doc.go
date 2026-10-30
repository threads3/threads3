// Package govern is the governance layer over the middleware framework:
// the declarative, strictly validated JSON form of an agent's built-in
// middleware (Config / Parse / Build / Inherit / CheckPermissions), the
// built-in catalog served to UIs, the registry of custom middleware
// factories, the trust pinning of repository config files, the
// permission presets of the usual trust tiers and (package remote) the
// external middleware protocol.
//
// Hosts (the platform builder, the general agent's settings) use it to
// let non-developers configure middleware safely. Code that assembles a
// chain in Go uses package runtime and package middleware directly and
// never needs this package; neither of them imports it.
package govern
