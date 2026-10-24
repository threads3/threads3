package config

import "errors"

// ErrMissingKey is returned when a required key is absent.
var ErrMissingKey = errors.New("config: missing key")

// ErrInvalidPort is returned for a malformed or out-of-range port.
var ErrInvalidPort = errors.New("config: invalid port")
