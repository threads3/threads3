// Package id generates unique identifiers.
package id

import (
	"crypto/rand"
	"encoding/hex"
	"strings"
)

// New returns a 16-byte random hex identifier with the given prefix.
func New(prefix string) string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return prefix + "_" + hex.EncodeToString(b[:])
}

const inboxMessagePrefix = "inbox-"

// InboxMessageID is the conversation message ID derived from a durable inbox
// entry. Keeping this derivation in one place matters because the entry is
// written before the model step while its user-message copy is committed only
// with the assistant response.
func InboxMessageID(entryID string) string {
	return inboxMessagePrefix + entryID
}

// InboxSourceID reverses InboxMessageID. The boolean is false when id is not
// an inbox-derived message ID.
func InboxSourceID(messageID string) (string, bool) {
	return strings.CutPrefix(messageID, inboxMessagePrefix)
}
