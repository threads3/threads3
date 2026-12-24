package agent

import (
	"context"
	"time"
	"unicode/utf8"

	"github.com/threads3/threads3/internal/id"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/schema"
)

// SteeringSource is optional middleware for hosts with an external inbox.
// The active writer polls sources in middleware order just before each new
// model request, after pending tool results. Replaying a recorded step never
// polls. A source cannot interrupt an in-flight operation or start a turn.
//
// Return pending user messages (text or media) in order, with stable
// nonempty IDs in the same namespace as Agent.Steer. Keep them
// available until SteeringRecorded reports a match. A failed request
// or commit can cause another poll. A source error stops this attempt before
// calling the model and leaves the step retryable with Continue.
type SteeringSource interface {
	Middleware
	PendingSteering(ctx context.Context, thread string) ([]schema.Message, error)
}

// PollSteering adapts a host inbox reader to SteeringSource middleware.
// Limit the batch size and authorize the thread at the source. A nil
// reader contributes no messages.
func PollSteering(name string, read func(context.Context, string) ([]schema.Message, error)) Middleware {
	return steeringReader{name: name, read: read}
}

type steeringReader struct {
	name string
	read func(context.Context, string) ([]schema.Message, error)
}

func (s steeringReader) Name() string { return s.name }

func (s steeringReader) PendingSteering(ctx context.Context, thread string) ([]schema.Message, error) {
	if s.read == nil {
		return nil, nil
	}
	return s.read(ctx, thread)
}

// SteeringRecorded checks an active branch (see Agent.Entries) for an
// inbox entry or input answer matching the given steering ID and payload.
// A different payload for the same ID is a state conflict. Recording
// guidance does not prove the model acted on it.
func SteeringRecorded(path []log.Entry, message schema.Message) (bool, error) {
	if message.ID == "" {
		return false, schema.Errorf(schema.CodeInvalidInput, "steering receipt requires a message ID")
	}
	scan, err := scanSteerPath(path)
	if err != nil {
		return false, err
	}
	fresh, err := filterSteeredMessages([]schema.Message{message}, scan.steered)
	return err == nil && len(fresh) == 0, err
}

func (a *Agent) pollSteering(ctx context.Context, thread string, path []log.Entry) ([]log.Entry, error) {
	var pending []schema.Message
	for _, mw := range a.mws {
		reader, ok := mw.(SteeringSource)
		if !ok {
			continue
		}
		batch, err := reader.PendingSteering(ctx, thread)
		if err != nil {
			return nil, err
		}
		for _, m := range batch {
			if m.ID == "" || !utf8.ValidString(m.ID) {
				return nil, schema.Errorf(schema.CodeInvalidInput, "steering source %q returned a message without a valid ID", mw.Name())
			}
			if err := validateInboxMessage(m); err != nil {
				return nil, schema.Wrap(err, schema.CodeInvalidInput, "invalid steering message")
			}
			for _, b := range m.Content {
				switch b.Type {
				case schema.BlockText, schema.BlockImage, schema.BlockDocument, schema.BlockAudio, schema.BlockVideo:
				default:
					return nil, schema.Errorf(schema.CodeInvalidInput, "steering source %q returned a non-user block %q", mw.Name(), b.Type)
				}
			}
		}
		pending = append(pending, batch...)
	}
	if len(pending) == 0 {
		return nil, nil
	}
	pending, err := dedupeSteerMessages(pending)
	if err != nil {
		return nil, err
	}
	scan, err := scanSteerPath(path)
	if err != nil {
		return nil, err
	}
	fresh, err := filterSteeredMessages(pending, scan.steered)
	if err != nil {
		return nil, err
	}

	entries := make([]log.Entry, 0, len(fresh))
	for _, m := range fresh {
		if m.Role == "" {
			m.Role = schema.RoleUser
		}
		if m.CreatedAt.IsZero() {
			m.CreatedAt = time.Now().UTC()
		}
		entry, err := inboxEntry.New(m)
		if err != nil {
			return nil, err
		}
		// The user-message copy refers to this entry before the store
		// assigns sequence numbers and branch parents to the batch.
		entry.ID = id.New("inbox")
		entries = append(entries, entry)
	}
	return entries, nil
}
