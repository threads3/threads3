package code

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"

	"github.com/threads3/threads3/log"
)

// ForkSession copies the current branch of thread into a new top-level
// session. Empty newID generates a random id. The fork point is the current
// leaf; entry-level fork selection belongs to the debug UI.
func (a *Agent) ForkSession(ctx context.Context, thread, newID string) (string, error) {
	if thread == "" {
		return "", fmt.Errorf("code: no session to fork")
	}
	if newID == "" {
		var raw [8]byte
		if _, err := rand.Read(raw[:]); err != nil {
			return "", err
		}
		newID = "fork-" + hex.EncodeToString(raw[:])
	}
	src, err := a.Env.Store.Open(ctx, thread, log.ReadOnly)
	if err != nil {
		return "", err
	}
	defer src.Close()
	fork, err := log.Fork(ctx, a.Env.Store, src, "", log.Header{ID: newID, Meta: map[string]string{"workdir": a.Env.Workdir}})
	if err != nil {
		return "", err
	}
	if err := fork.Close(); err != nil {
		return "", err
	}
	return newID, nil
}

// SessionTree renders top-level sessions and fork descendants known to the
// project store.
func (e *Environment) SessionTree(ctx context.Context) (string, error) {
	infos, err := e.Sessions(ctx)
	if err != nil {
		return "", err
	}
	sort.Slice(infos, func(i, j int) bool { return infos[i].Header.ID < infos[j].Header.ID })
	children := map[string][]log.Info{}
	var roots []log.Info
	for _, info := range infos {
		if info.Header.Parent != "" {
			children[info.Header.Parent] = append(children[info.Header.Parent], info)
		} else {
			roots = append(roots, info)
		}
	}
	var b strings.Builder
	var walk func(log.Info, string)
	walk = func(info log.Info, prefix string) {
		b.WriteString(prefix + info.Header.ID + "\n")
		for _, child := range children[info.Header.ID] {
			walk(child, prefix+"  ")
		}
	}
	for _, root := range roots {
		walk(root, "")
	}
	if b.Len() == 0 {
		return "no sessions", nil
	}
	return strings.TrimRight(b.String(), "\n"), nil
}
