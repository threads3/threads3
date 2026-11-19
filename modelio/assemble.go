package modelio

import (
	"bytes"
	"encoding/json"
	"strings"
)

// Assemble rebuilds the complete response a non-streaming call would have
// returned from a recorded SSE stream: the Responses API (its terminal
// response.* event), Anthropic Messages events and OpenAI-compatible chat
// completion chunks. ok is false when raw is not a stream or a data line
// does not parse (a cut or unknown stream keeps its raw form).
func Assemble(raw string) (out json.RawMessage, chunks int, ok bool) {
	evs, ok := sseEvents(raw)
	if !ok || len(evs) == 0 {
		return nil, 0, false
	}
	for i := len(evs) - 1; i >= 0; i-- {
		switch str(evs[i]["type"]) {
		case "response.completed", "response.incomplete", "response.failed":
			if r, isObj := evs[i]["response"].(map[string]any); isObj {
				return marshal(r), len(evs), true
			}
		}
	}
	for _, e := range evs {
		if str(e["type"]) == "message_start" {
			return marshal(anthropic(evs)), len(evs), true
		}
	}
	return chat(evs), len(evs), true
}

// sseEvents parses the JSON data payloads of an SSE body; ok is false for
// a body that is not SSE or has a data line that is not JSON.
func sseEvents(raw string) ([]map[string]any, bool) {
	var out []map[string]any
	sse := false
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimRight(line, "\r")
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		sse = true
		data := strings.TrimSpace(line[5:])
		if data == "" || data == "[DONE]" {
			continue
		}
		dec := json.NewDecoder(strings.NewReader(data))
		dec.UseNumber() // keep ids and token counts exact
		var v any
		if dec.Decode(&v) != nil {
			return nil, false
		}
		if m, isObj := v.(map[string]any); isObj {
			out = append(out, m)
		}
	}
	return out, sse
}

func anthropic(evs []map[string]any) map[string]any {
	msg := map[string]any{}
	var blocks []map[string]any
	partial := map[int]string{}
	block := func(i int) map[string]any {
		for len(blocks) <= i {
			blocks = append(blocks, nil)
		}
		if blocks[i] == nil {
			blocks[i] = map[string]any{}
		}
		return blocks[i]
	}
	for _, d := range evs {
		idx := num(d["index"])
		switch str(d["type"]) {
		case "message_start":
			if m, isObj := d["message"].(map[string]any); isObj {
				msg = m
			}
		case "content_block_start":
			if cb, isObj := d["content_block"].(map[string]any); isObj {
				block(idx)
				blocks[idx] = cb
			}
		case "content_block_delta":
			dl, _ := d["delta"].(map[string]any)
			b := block(idx)
			switch str(dl["type"]) {
			case "text_delta":
				b["text"] = str(b["text"]) + str(dl["text"])
			case "thinking_delta":
				b["thinking"] = str(b["thinking"]) + str(dl["thinking"])
			case "signature_delta":
				b["signature"] = dl["signature"]
			case "input_json_delta":
				partial[idx] += str(dl["partial_json"])
			}
		case "content_block_stop":
			if p, has := partial[idx]; has {
				var in any
				if p == "" {
					p = "{}"
				}
				if json.Unmarshal([]byte(p), &in) == nil {
					block(idx)["input"] = in
				} else {
					block(idx)["input"] = p
				}
			}
		case "message_delta":
			if dl, isObj := d["delta"].(map[string]any); isObj {
				for k, v := range dl {
					msg[k] = v
				}
			}
			if u, isObj := d["usage"].(map[string]any); isObj {
				cur, _ := msg["usage"].(map[string]any)
				if cur == nil {
					cur = map[string]any{}
				}
				for k, v := range u {
					cur[k] = v
				}
				msg["usage"] = cur
			}
		case "error":
			msg["error"] = d["error"]
		}
	}
	content := []any{}
	for _, b := range blocks {
		if b != nil {
			content = append(content, b)
		}
	}
	msg["content"] = content
	return msg
}

// chat assembles chat.completion.chunk events, keeping the field order of
// a non-streaming chat.completion.
func chat(evs []map[string]any) json.RawMessage {
	top := map[string]any{}
	var choices []map[string]any
	for _, d := range evs {
		for _, k := range []string{"id", "model", "created", "provider", "system_fingerprint", "service_tier"} {
			if v, has := d[k]; has && v != nil && top[k] == nil {
				top[k] = v
			}
		}
		if u, isObj := d["usage"].(map[string]any); isObj {
			top["usage"] = u
		}
		if e, isObj := d["error"].(map[string]any); isObj {
			top["error"] = e
		}
		chs, _ := d["choices"].([]any)
		for _, x := range chs {
			ch, _ := x.(map[string]any)
			if ch == nil {
				continue
			}
			i := num(ch["index"])
			for len(choices) <= i {
				choices = append(choices, nil)
			}
			if choices[i] == nil {
				choices[i] = map[string]any{"index": i, "message": map[string]any{}, "finish_reason": nil}
			}
			c := choices[i]
			if dl, isObj := ch["delta"].(map[string]any); isObj {
				mergeDelta(c["message"].(map[string]any), dl)
			}
			for _, k := range []string{"finish_reason", "native_finish_reason", "logprobs"} {
				if v, has := ch[k]; has && v != nil {
					c[k] = v
				}
			}
		}
	}
	list := []any{}
	for _, c := range choices {
		if c != nil {
			list = append(list, c)
		}
	}
	var b bytes.Buffer
	b.WriteByte('{')
	first := true
	field := func(k string, v any) {
		if !first {
			b.WriteByte(',')
		}
		first = false
		kb, _ := json.Marshal(k)
		b.Write(kb)
		b.WriteByte(':')
		b.Write(marshal(v))
	}
	for _, k := range []string{"id", "provider", "model", "object", "created", "choices", "system_fingerprint", "service_tier", "usage", "error"} {
		switch k {
		case "object":
			field(k, "chat.completion")
		case "choices":
			field(k, list)
		default:
			if v := top[k]; v != nil {
				field(k, v)
			}
		}
	}
	b.WriteByte('}')
	return b.Bytes()
}

// mergeDelta merges a streamed delta into acc: strings concatenate (not
// role/id/type/format), tool_calls / reasoning_details merge by index,
// objects recurse, everything else overwrites.
func mergeDelta(acc, delta map[string]any) {
	for k, v := range delta {
		if v == nil {
			if _, has := acc[k]; !has {
				acc[k] = nil
			}
			continue
		}
		cur := acc[k]
		switch vv := v.(type) {
		case string:
			if cs, isStr := cur.(string); isStr && k != "role" && k != "id" && k != "type" && k != "format" {
				acc[k] = cs + vv
			} else {
				acc[k] = vv
			}
		case []any:
			switch k {
			case "tool_calls":
				acc[k] = mergeIndexed(cur, vv, func(x map[string]any) string { return jsonText(x["index"]) })
			case "reasoning_details":
				acc[k] = mergeIndexed(cur, vv, func(x map[string]any) string { return str(x["type"]) + ":" + jsonText(x["index"]) })
			default:
				acc[k] = vv
			}
		case map[string]any:
			if cm, isObj := cur.(map[string]any); isObj {
				mergeDelta(cm, vv)
			} else {
				acc[k] = vv
			}
		default:
			acc[k] = v
		}
	}
}

func mergeIndexed(cur any, items []any, key func(map[string]any) string) []any {
	acc, _ := cur.([]any)
	for _, x := range items {
		it, _ := x.(map[string]any)
		if it == nil {
			continue
		}
		merged := false
		for _, a := range acc {
			if am, isObj := a.(map[string]any); isObj && key(am) == key(it) {
				mergeDelta(am, it)
				merged = true
				break
			}
		}
		if !merged {
			acc = append(acc, it)
		}
	}
	return acc
}

func str(v any) string {
	s, _ := v.(string)
	return s
}

func num(v any) int {
	if n, isNum := v.(json.Number); isNum {
		i, _ := n.Int64()
		return int(i)
	}
	return 0
}

func jsonText(v any) string {
	if v == nil {
		return "0"
	}
	return string(marshal(v))
}

func marshal(v any) json.RawMessage {
	b, _ := json.Marshal(v)
	return b
}
