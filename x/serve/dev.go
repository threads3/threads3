package serve

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/threads3/threads3/agent"
	"github.com/threads3/threads3/internal/tokens"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model/catalog"
	"github.com/threads3/threads3/schema"
)

func decodeJSONValue(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	return v, nil
}

func redactValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			lk := strings.ToLower(k)
			if lk == "authorization" || lk == "proxy-authorization" || lk == "api_key" || lk == "api-key" || lk == "apikey" || lk == "x-api-key" || lk == "token" || lk == "access_token" || lk == "refresh_token" || lk == "secret" || lk == "secret_key" || lk == "client_secret" || lk == "private_key" || lk == "password" || lk == "credential" || lk == "credentials" {
				x[k] = "[redacted]"
			} else {
				x[k] = redactValue(val)
			}
		}
		return x
	case []any:
		for i := range x {
			x[i] = redactValue(x[i])
		}
		return x
	default:
		return v
	}
}

func redacted(v any) any {
	raw, err := json.Marshal(v)
	if err != nil {
		return "[unrepresentable]"
	}
	x, err := decodeJSONValue(raw)
	if err != nil {
		return "[unrepresentable]"
	}
	return redactValue(x)
}

func redactedEntry(e log.Entry) log.Entry {
	e.Data = append(json.RawMessage(nil), e.Data...)
	v, err := decodeJSONValue(e.Data)
	if err != nil {
		e.Data = json.RawMessage(`{"redacted":true}`)
		return e
	}
	raw, err := json.Marshal(redactValue(v))
	if err != nil {
		e.Data = json.RawMessage(`{"redacted":true}`)
		return e
	}
	e.Data = raw
	return e
}

func devLimit(r *http.Request, def, max int) (int, bool) {
	limit := def
	if q := r.URL.Query().Get("limit"); q != "" {
		n, err := strconv.Atoi(q)
		if err != nil || n < 1 {
			return 0, false
		}
		limit = n
	}
	if limit > max {
		limit = max
	}
	return limit, true
}

func (s *Server) devPath(r *http.Request) ([]log.Entry, log.Handle, error) {
	h, err := s.cfg.Store.Open(r.Context(), r.PathValue("id"), log.ReadOnly)
	if err != nil {
		return nil, nil, err
	}
	all, err := log.All(r.Context(), h)
	if err != nil {
		h.Close()
		return nil, nil, err
	}
	path, err := log.Path(all, h.Leaf())
	if err != nil {
		h.Close()
		return nil, nil, err
	}
	return path, h, nil
}

func (s *Server) handleDevThreads(w http.ResponseWriter, r *http.Request) {
	limit, ok := devLimit(r, 100, 1000)
	if !ok {
		writeErr(w, errBadRequest("invalid limit"))
		return
	}
	infos, err := s.cfg.Store.List(r.Context())
	if err != nil {
		writeErr(w, err)
		return
	}
	agentName := r.URL.Query().Get("agent")
	wantStatus := r.URL.Query().Get("status")
	prefix := ""
	if s.cfg.Auth != nil {
		p, err := s.cfg.Auth.Authenticate(r.Context(), r)
		if err == nil {
			prefix = p.Tenant + "/"
			if !hasScope(p, ScopeAdmin) {
				prefix += p.User + "/"
			}
		}
	}
	out := make([]map[string]any, 0, min(limit, len(infos)))
	for _, info := range infos {
		if len(out) == limit {
			break
		}
		id := info.Header.ID
		if prefix != "" && !strings.HasPrefix(id, prefix) {
			continue
		}
		if agentName != "" && info.Header.Meta["agent"] != agentName {
			continue
		}
		status, pending, err := s.projectThread(r.Context(), id)
		if err != nil {
			continue
		}
		if active := s.activeRunStatus(r.Context(), id); active != "" && status != "outcome_unknown" {
			status = active
		}
		if wantStatus != "" && status != wantStatus {
			continue
		}
		out = append(out, map[string]any{
			"id": id, "agent": info.Header.Meta["agent"], "entries": info.Entries, "updated": info.Updated,
			"parent": info.Header.Parent, "forked_at": info.Header.ForkedAt, "status": status, "pending": len(pending),
		})
	}
	writeJSON(w, 200, map[string]any{"threads": out})
}

type devTreeEntry struct {
	log.Entry
	Active bool `json:"active"`
}

func (s *Server) handleDevTree(w http.ResponseWriter, r *http.Request) {
	limit, ok := devLimit(r, 5000, 20000)
	if !ok {
		writeErr(w, errBadRequest("invalid limit"))
		return
	}
	h, err := s.cfg.Store.Open(r.Context(), r.PathValue("id"), log.ReadOnly)
	if err != nil {
		writeErr(w, err)
		return
	}
	defer h.Close()
	all, err := log.All(r.Context(), h)
	if err != nil {
		writeErr(w, err)
		return
	}
	path, err := log.Path(all, h.Leaf())
	if err != nil {
		writeErr(w, err)
		return
	}
	active := map[string]bool{}
	for _, e := range path {
		active[e.ID] = true
	}
	total := len(all)
	truncated := total > limit
	if truncated {
		all = all[len(all)-limit:]
	}
	entries := make([]devTreeEntry, 0, len(all))
	for _, e := range all {
		entries = append(entries, devTreeEntry{Entry: redactedEntry(e), Active: active[e.ID]})
	}
	writeJSON(w, 200, map[string]any{"leaf": h.Leaf(), "total": total, "entries": entries, "truncated": truncated, "write": s.cfg.DevWrite})
}

type devTimelineItem struct {
	Kind       string     `json:"kind"`
	Key        string     `json:"key,omitempty"`
	Status     string     `json:"status"`
	Entry      string     `json:"entry"`
	Seq        int64      `json:"seq"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
	EndedAt    *time.Time `json:"ended_at,omitempty"`
	DurationMS int64      `json:"duration_ms,omitempty"`
	Error      string     `json:"error,omitempty"`
	Thread     string     `json:"thread,omitempty"`
}

func timePtr(t time.Time) *time.Time { return &t }

func closeTimeline(items []devTimelineItem, open map[string]int, key, status string, at time.Time, errText string) {
	i, ok := open[key]
	if !ok {
		return
	}
	items[i].Status = status
	items[i].EndedAt = timePtr(at)
	items[i].DurationMS = at.Sub(*items[i].StartedAt).Milliseconds()
	items[i].Error = errText
	delete(open, key)
}

func (s *Server) handleDevTimeline(w http.ResponseWriter, r *http.Request) {
	path, h, err := s.devPath(r)
	if h != nil {
		defer h.Close()
	}
	if err != nil {
		writeErr(w, err)
		return
	}
	items := []devTimelineItem{}
	openEffects := map[string]int{}
	openAwaits := map[string]int{}
	for _, e := range path {
		switch e.Type {
		case log.Step.Name():
			d, err := log.Step.Decode(e)
			if err != nil {
				writeErr(w, err)
				return
			}
			status, errText := "done", ""
			if d.Error != nil {
				status, errText = "failed", d.Error.Message
			}
			items = append(items, devTimelineItem{Kind: "step", Key: d.Key, Status: status, Entry: e.ID, Seq: e.Seq, StartedAt: timePtr(e.Time), EndedAt: timePtr(e.Time), Error: errText})
		case log.Go.Name():
			d, err := log.Go.Decode(e)
			if err != nil {
				writeErr(w, err)
				return
			}
			items = append(items, devTimelineItem{Kind: "go", Key: d.Key, Status: "declared", Entry: e.ID, Seq: e.Seq, StartedAt: timePtr(e.Time)})
		case log.Effect.Name():
			d, err := log.Effect.Decode(e)
			if err != nil {
				writeErr(w, err)
				return
			}
			if d.Phase == log.EffectPhaseStarted {
				openEffects[d.Key] = len(items)
				items = append(items, devTimelineItem{Kind: "effect", Key: d.Key, Status: "started", Entry: e.ID, Seq: e.Seq, StartedAt: timePtr(e.Time)})
			} else {
				errText := ""
				status := "finished"
				if d.Error != nil {
					status, errText = "failed", d.Error.Message
				}
				if _, ok := openEffects[d.Key]; !ok {
					items = append(items, devTimelineItem{Kind: "effect", Key: d.Key, Status: status, Entry: e.ID, Seq: e.Seq, EndedAt: timePtr(e.Time), Error: errText})
				} else {
					closeTimeline(items, openEffects, d.Key, status, e.Time, errText)
				}
			}
		case log.Await.Name():
			d, err := log.Await.Decode(e)
			if err != nil {
				writeErr(w, err)
				return
			}
			openAwaits[d.Key] = len(items)
			items = append(items, devTimelineItem{Kind: "await", Key: d.Key, Status: "waiting", Entry: e.ID, Seq: e.Seq, StartedAt: timePtr(e.Time)})
		case log.Resume.Name():
			d, err := log.Resume.Decode(e)
			if err != nil {
				writeErr(w, err)
				return
			}
			closeTimeline(items, openAwaits, d.Key, "resumed", e.Time, "")
		case log.Reconcile.Name():
			d, err := log.Reconcile.Decode(e)
			if err != nil {
				writeErr(w, err)
				return
			}
			items = append(items, devTimelineItem{Kind: "reconcile", Key: d.Key, Status: string(d.Verdict), Entry: e.ID, Seq: e.Seq, StartedAt: timePtr(e.Time)})
		case log.Child.Name():
			d, err := log.Child.Decode(e)
			if err != nil {
				writeErr(w, err)
				return
			}
			items = append(items, devTimelineItem{Kind: "child", Key: d.Key, Status: "started", Entry: e.ID, Seq: e.Seq, StartedAt: timePtr(e.Time), Thread: d.Thread})
		}
	}
	writeJSON(w, 200, map[string]any{"items": items})
}

func (s *Server) handleDevContext(w http.ResponseWriter, r *http.Request) {
	path, h, err := s.devPath(r)
	if h != nil {
		defer h.Close()
	}
	if err != nil {
		writeErr(w, err)
		return
	}
	view, err := log.BuildView(path)
	if err != nil {
		writeErr(w, err)
		return
	}
	sections := make([]map[string]any, 0, len(view.System.Sections))
	sectionTokens := int64(0)
	for _, sec := range view.System.Sections {
		n := tokens.Text(sec.Text)
		sectionTokens += n
		sections = append(sections, map[string]any{"name": sec.Name, "text": sec.Text, "tokens": n})
	}
	toolsOut := make([]map[string]any, 0, len(view.System.Tools))
	toolTokens := int64(0)
	for _, t := range view.System.Tools {
		n := tokens.Tool(t.Name, t.Description, t.InputSchema)
		toolTokens += n
		toolsOut = append(toolsOut, map[string]any{"name": t.Name, "description": t.Description, "input_schema": t.InputSchema, "tokens": n})
	}
	msgs := make([]map[string]any, 0, len(view.Messages))
	messageTokens := int64(0)
	for i, m := range view.Messages {
		n := tokens.Message(m)
		messageTokens += n
		source := ""
		if i < len(view.Sources) {
			source = view.Sources[i]
		}
		msgs = append(msgs, map[string]any{"message": m, "source_entry": source, "tokens": n})
	}
	writeJSON(w, 200, redacted(map[string]any{
		"model": view.Model, "system_sections": sections, "tools": toolsOut, "messages": msgs,
		"tokens": map[string]int64{"system": sectionTokens, "tools": toolTokens, "messages": messageTokens, "total": sectionTokens + toolTokens + messageTokens},
	}))
}

func (s *Server) handleDevModelIO(w http.ResponseWriter, r *http.Request) {
	limit, ok := devLimit(r, 50, 200)
	if !ok {
		writeErr(w, errBadRequest("invalid limit"))
		return
	}
	path, h, err := s.devPath(r)
	if h != nil {
		defer h.Close()
	}
	if err != nil {
		writeErr(w, err)
		return
	}
	type exchange struct {
		Entry    string    `json:"entry"`
		Seq      int64     `json:"seq"`
		Time     time.Time `json:"time"`
		Request  any       `json:"request"`
		Response any       `json:"response,omitempty"`
	}
	var all []exchange
	for _, e := range path {
		if e.Type != "agent.model_exchange" {
			continue
		}
		var x agent.ModelExchange
		if json.Unmarshal(e.Data, &x) != nil {
			continue
		}
		all = append(all, exchange{Entry: e.ID, Seq: e.Seq, Time: e.Time, Request: redacted(x.Request), Response: redacted(x.Response)})
	}
	offset := 0
	if q := r.URL.Query().Get("offset"); q != "" {
		offset, err = strconv.Atoi(q)
		if err != nil || offset < 0 {
			writeErr(w, errBadRequest("invalid offset"))
			return
		}
	}
	total := len(all)
	if offset > len(all) {
		all = nil
	} else {
		all = all[offset:min(offset+limit, len(all))]
	}
	writeJSON(w, 200, map[string]any{"exchanges": all, "total": total, "offset": offset, "limit": limit})
}

func entryChain(all []log.Entry, id string) ([]log.Entry, error) {
	byID := make(map[string]log.Entry, len(all))
	for _, e := range all {
		byID[e.ID] = e
	}
	var rev []log.Entry
	seen := map[string]bool{}
	for id != "" {
		if seen[id] {
			return nil, fmt.Errorf("log: compare: cycle at %q", id)
		}
		seen[id] = true
		e, ok := byID[id]
		if !ok {
			return nil, errNotFound("compare entry not found")
		}
		rev = append(rev, e)
		id = e.Parent
	}
	out := make([]log.Entry, len(rev))
	for i := range rev {
		out[len(rev)-1-i] = rev[i]
	}
	return out, nil
}

func commonPrefix(a, b []log.Entry) int {
	n := 0
	for n < len(a) && n < len(b) && a[n].ID == b[n].ID {
		n++
	}
	return n
}

func redactedEntries(in []log.Entry) []devTreeEntry {
	out := make([]devTreeEntry, len(in))
	for i, e := range in {
		out[i] = devTreeEntry{Entry: redactedEntry(e)}
	}
	return out
}

func (s *Server) handleDevCompare(w http.ResponseWriter, r *http.Request) {
	h, err := s.cfg.Store.Open(r.Context(), r.PathValue("id"), log.ReadOnly)
	if err != nil {
		writeErr(w, err)
		return
	}
	defer h.Close()
	all, err := log.All(r.Context(), h)
	if err != nil {
		writeErr(w, err)
		return
	}
	aID, bID := r.URL.Query().Get("a"), r.URL.Query().Get("b")
	if aID == "" || bID == "" {
		writeErr(w, errBadRequest("compare needs a and b entry ids"))
		return
	}
	a, err := entryChain(all, aID)
	if err != nil {
		writeErr(w, err)
		return
	}
	b, err := entryChain(all, bID)
	if err != nil {
		writeErr(w, err)
		return
	}
	limit, ok := devLimit(r, 200, 1000)
	if !ok {
		writeErr(w, errBadRequest("invalid limit"))
		return
	}
	n := commonPrefix(a, b)
	aOnly, bOnly := a[n:], b[n:]
	aTotal, bTotal := len(aOnly), len(bOnly)
	truncated := false
	if len(aOnly) > limit {
		aOnly = aOnly[:limit]
		truncated = true
	}
	if len(bOnly) > limit {
		bOnly = bOnly[:limit]
		truncated = true
	}
	writeJSON(w, 200, map[string]any{
		"common": n, "a_only": redactedEntries(aOnly), "b_only": redactedEntries(bOnly),
		"a_total": aTotal, "b_total": bTotal, "truncated": truncated,
		"diverged": len(a) != n || len(b) != n,
	})
}

func (s *Server) handleDevApprovals(w http.ResponseWriter, r *http.Request) {
	status, pending, err := s.projectThread(r.Context(), r.PathValue("id"))
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, 200, redacted(map[string]any{"status": status, "pending": pending, "write": s.cfg.DevWrite}))
}

func (s *Server) handleDevWorkflow(w http.ResponseWriter, r *http.Request) {
	path, h, err := s.devPath(r)
	if h != nil {
		defer h.Close()
	}
	if err != nil {
		writeErr(w, err)
		return
	}
	type node struct {
		ID    string    `json:"id"`
		Key   string    `json:"key"`
		Kind  string    `json:"kind"`
		Entry string    `json:"entry"`
		Time  time.Time `json:"time"`
		Error string    `json:"error,omitempty"`
	}
	var nodes []node
	var edges []map[string]string
	last := ""
	add := func(kind, key, entry string, at time.Time, errText string) {
		id := kind + ":" + key
		nodes = append(nodes, node{ID: id, Key: key, Kind: kind, Entry: entry, Time: at, Error: errText})
		if last != "" {
			edges = append(edges, map[string]string{"from": last, "to": id})
		}
		last = id
	}
	for _, e := range path {
		switch e.Type {
		case log.Step.Name():
			if d, err := log.Step.Decode(e); err == nil {
				errText := ""
				if d.Error != nil {
					errText = d.Error.Message
				}
				add("step", d.Key, e.ID, e.Time, errText)
			}
		case log.Effect.Name():
			if d, err := log.Effect.Decode(e); err == nil && d.Phase == log.EffectPhaseFinished {
				errText := ""
				if d.Error != nil {
					errText = d.Error.Message
				}
				add("effect", d.Key, e.ID, e.Time, errText)
			}
		case log.Await.Name():
			if d, err := log.Await.Decode(e); err == nil {
				add("await", d.Key, e.ID, e.Time, "")
			}
		case log.Child.Name():
			if d, err := log.Child.Decode(e); err == nil {
				add("child", d.Key, e.ID, e.Time, "")
			}
		}
	}
	writeJSON(w, 200, map[string]any{"nodes": nodes, "edges": edges, "inferred": true})
}

func (s *Server) handleDevExtensions(w http.ResponseWriter, r *http.Request) {
	path, h, err := s.devPath(r)
	if h != nil {
		defer h.Close()
	}
	if err != nil {
		writeErr(w, err)
		return
	}
	type observed struct {
		Type  string    `json:"type"`
		Count int       `json:"count"`
		First time.Time `json:"first"`
		Last  time.Time `json:"last"`
	}
	byType := map[string]*observed{}
	for _, e := range path {
		o := byType[e.Type]
		if o == nil {
			o = &observed{Type: e.Type, First: e.Time}
			byType[e.Type] = o
		}
		o.Count++
		o.Last = e.Time
	}
	out := make([]observed, 0, len(byType))
	for _, o := range byType {
		out = append(out, *o)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Type < out[j].Type })
	agentName, agentErr := s.threadAgent(r.Context(), r.PathValue("id"), "")
	if agentErr == nil {
		if reg, ok := s.cfg.Agents.registration(agentName); ok && reg.info.Diagnostics != nil && reg.info.Diagnostics.Extensions != nil {
			if snapshot, present := reg.info.Diagnostics.Extensions(); present {
				writeJSON(w, 200, redacted(map[string]any{"observed_types": out, "registry_available": true, "snapshot": snapshot}))
				return
			}
		}
	}
	writeJSON(w, 200, map[string]any{"observed_types": out, "registry_available": false})
}

func generatedAssistantMessage(path []log.Entry, index int) bool {
	for i := index + 1; i < len(path); i++ {
		if path[i].Type != log.Step.Name() {
			continue
		}
		d, err := log.Step.Decode(path[i])
		if err != nil {
			return false
		}
		key := d.Key
		if slash := strings.LastIndexByte(key, '/'); slash >= 0 {
			key = key[slash+1:]
		}
		return strings.HasPrefix(key, "model#")
	}
	return false
}

func (s *Server) handleDevUsage(w http.ResponseWriter, r *http.Request) {
	path, h, err := s.devPath(r)
	if h != nil {
		defer h.Close()
	}
	if err != nil {
		writeErr(w, err)
		return
	}
	byModel := map[string]*schema.Usage{}
	providers := map[string]string{}
	providerConflict := map[string]bool{}
	unknown := 0
	add := func(provider, model string, u *schema.Usage) {
		if model == "" {
			model = "unknown"
		}
		if provider != "" {
			if prev := providers[model]; prev != "" && prev != provider {
				providerConflict[model] = true
			}
			providers[model] = provider
		}
		cur := byModel[model]
		if cur == nil {
			cur = &schema.Usage{Known: true}
			byModel[model] = cur
		}
		if u == nil {
			cur.Known = false
			unknown++
			return
		}
		cur.Add(u)
		if !u.Known {
			unknown++
		}
	}
	for i, e := range path {
		switch e.Type {
		case log.Message.Name():
			m, err := log.Message.Decode(e)
			if err != nil || m.Role != schema.RoleAssistant || !generatedAssistantMessage(path, i) {
				continue
			}
			add(m.Provider, m.Model, m.Usage)
		case log.Usage.Name():
			d, err := log.Usage.Decode(e)
			if err != nil {
				continue
			}
			u := d.Usage
			add(d.Provider, d.Model, &u)
		}
	}
	total := schema.Usage{Known: true}
	models := map[string]schema.Usage{}
	cat := catalog.DefaultCatalog()
	var usd float64
	priced := false
	complete := true
	var unpriced []string
	for name, u := range byModel {
		models[name] = *u
		total.Add(u)
		if !u.Known {
			complete = false
		}
		spec := name
		if p := providers[name]; p != "" {
			spec = p + ":" + name
		}
		if providerConflict[name] {
			unpriced = append(unpriced, name)
			complete = false
			continue
		}
		entry, ok := cat.Lookup(spec)
		if !ok {
			if name != "unknown" {
				unpriced = append(unpriced, name)
			}
			complete = false
			continue
		}
		if c, ok := entry.Cost(*u); ok {
			usd += c
			priced = true
		} else {
			complete = false
		}
	}
	sort.Strings(unpriced)
	var cost any
	if priced || len(byModel) > 0 {
		cost = map[string]any{"usd": usd, "complete": complete, "unpriced_models": unpriced}
	}
	writeJSON(w, 200, map[string]any{"total": total, "models": models, "unknown_calls": unknown, "cost": cost})
}
