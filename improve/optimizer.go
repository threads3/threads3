package improve

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/threads3/threads3/assets"
	"github.com/threads3/threads3/log"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// Candidate is a proposed structured asset update. Asset names the target
// kind/name. Evaluation pins the immutable base separately in Base (or
// BaseMissing for a new asset).
type Candidate struct {
	Optimizer string       `json:"optimizer"`
	Asset     assets.Ref   `json:"asset"`
	Patch     assets.Patch `json:"patch"`
	Reason    string       `json:"reason"`
	Signals   []string     `json:"signals,omitempty"`
	// Base is the exact immutable version the patch was evaluated against.
	// BaseMissing records that the target did not exist at evaluation time.
	Base        assets.Ref `json:"base,omitempty"`
	BaseMissing bool       `json:"base_missing,omitempty"`
}

// ProposeInput is the immutable evidence batch handed to every optimizer.
type ProposeInput struct {
	Agent        string
	Signals      []Signal
	Clusters     []IssueCluster
	Trajectories map[string][]log.Entry
	// Assets maps AssetKey(kind,name) to the current exact asset content.
	Assets map[string]assets.Asset
}

// Optimizer converts evidence into structured candidate patches. An
// optimizer returns no candidate when its evidence is absent; ordinary
// evidence quality problems must not abort the whole improvement run.
type Optimizer interface {
	Name() string
	Propose(context.Context, ProposeInput) ([]Candidate, error)
}

// PromptRewriter proposes additions or replacements to a prompt asset from
// negative feedback, rejections and failure clusters. Model is optional;
// without one (or when the model call fails) it emits deterministic corrective guidance.
type PromptRewriter struct {
	Model model.Model
	// Asset selects the prompt kind/name. Version and Digest are ignored;
	// evaluation always guards the current latest base.
	Asset assets.Ref
}

func (o PromptRewriter) Name() string { return "prompt_rewriter" }

func (o PromptRewriter) Propose(ctx context.Context, in ProposeInput) ([]Candidate, error) {
	ref := o.Asset
	if ref.Kind == "" {
		ref.Kind = "prompt"
	}
	if ref.Name == "" {
		ref.Name = DefaultPromptName(in.Agent)
	}
	var negative []Signal
	targetKey := AssetKey(ref.Kind, ref.Name)
	for _, s := range in.Signals {
		if s.Kind == SignalPositive {
			continue
		}
		if s.Asset != "" && s.Asset != targetKey {
			continue
		}
		negative = append(negative, s)
	}
	if len(negative) == 0 {
		return nil, nil
	}
	base := assetText(in.Assets, ref.Kind, ref.Name)
	guidance := deterministicGuidance(negative)
	modelFallback := false
	if o.Model != nil {
		text, err := askModel(ctx, o.Model, "You rewrite agent system prompts. Produce concise operational guidance that prevents the listed failures. Do not repeat secrets or private data.", promptRewriteInput(base, negative))
		if err == nil && strings.TrimSpace(text) != "" {
			guidance = strings.TrimSpace(text)
		} else {
			modelFallback = true
		}
	}
	patch := assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchUpsertSection, Section: "Learned failure guidance", Text: guidance}}}
	return []Candidate{{
		Optimizer: o.Name(),
		Asset:     assets.Ref{Kind: ref.Kind, Name: ref.Name, Version: ref.Version, Digest: ref.Digest},
		Patch:     patch,
		Reason:    fmt.Sprintf("%d negative feedback or failure signals%s", len(negative), fallbackNote(modelFallback)),
		Signals:   signalIDs(negative),
	}}, nil
}

// ToolDescriber rewrites tool description assets for tools whose calls are
// rejected or fail. Tools maps tool names to description asset names; absent
// entries use DefaultToolName.
type ToolDescriber struct {
	Model model.Model
	Tools map[string]string
}

func (o ToolDescriber) Name() string { return "tool_describer" }

func (o ToolDescriber) Propose(ctx context.Context, in ProposeInput) ([]Candidate, error) {
	byTool := map[string][]Signal{}
	for _, s := range in.Signals {
		if s.Tool != "" && (s.Kind == SignalToolError || s.Kind == SignalApprovalRejected || s.Kind == SignalNegative) {
			byTool[s.Tool] = append(byTool[s.Tool], s)
		}
	}
	tools := make([]string, 0, len(byTool))
	for tool := range byTool {
		tools = append(tools, tool)
	}
	sort.Strings(tools)
	var out []Candidate
	for _, tool := range tools {
		signals := byTool[tool]
		name := ""
		if o.Tools != nil {
			name = o.Tools[tool]
		}
		if name == "" {
			name = DefaultToolName(in.Agent, tool)
		}
		base := assetText(in.Assets, "tool_desc", name)
		guidance := deterministicToolGuidance(tool, signals)
		modelFallback := false
		if o.Model != nil {
			text, err := askModel(ctx, o.Model, "You rewrite tool descriptions. Produce concise pre-call guidance that prevents the listed failures without changing the tool's contract.", toolRewriteInput(tool, base, signals))
			if err == nil && strings.TrimSpace(text) != "" {
				guidance = strings.TrimSpace(text)
			} else {
				modelFallback = true
			}
		}
		out = append(out, Candidate{
			Optimizer: o.Name(),
			Asset:     assets.Ref{Kind: "tool_desc", Name: name},
			Patch:     assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchUpsertSection, Section: "Failure lessons: " + tool, Text: guidance}}},
			Reason:    fmt.Sprintf("tool %s has %d failure signals%s", tool, len(signals), fallbackNote(modelFallback)),
			Signals:   signalIDs(signals),
		})
	}
	return out, nil
}

// SkillDistiller turns repeatedly successful behavior into a skill asset.
// SkillName defaults to <agent>/skills/distilled.
type SkillDistiller struct {
	Model     model.Model
	SkillName string
}

func (o SkillDistiller) Name() string { return "skill_distiller" }

func (o SkillDistiller) Propose(ctx context.Context, in ProposeInput) ([]Candidate, error) {
	positive := positiveSignals(in.Signals)
	if len(positive) == 0 {
		return nil, nil
	}
	examples := successfulExamples(positive, in.Trajectories, 5)
	if len(examples) == 0 {
		return nil, nil
	}
	name := o.SkillName
	if name == "" {
		name = sanitizeName(in.Agent) + "/skills/distilled"
	}
	body := strings.Join(examples, "\n\n")
	modelFallback := false
	if o.Model != nil {
		text, err := askModel(ctx, o.Model, "You distill successful agent trajectories into reusable markdown guidance. Return only the replacement body for the \"Distilled successful behavior\" section.", strings.Join(examples, "\n\n---\n\n"))
		if err == nil && strings.TrimSpace(text) != "" {
			body = strings.TrimSpace(text)
		} else {
			modelFallback = true
		}
	}
	return []Candidate{{
		Optimizer: o.Name(),
		Asset:     assets.Ref{Kind: "skill", Name: name},
		Patch:     assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchUpsertSection, Section: "Distilled successful behavior", Text: body}}},
		Reason:    fmt.Sprintf("%d positive signals with complete successful examples%s", len(examples), fallbackNote(modelFallback)),
		Signals:   signalIDs(positive),
	}}, nil
}

// FewShotSelector selects successful question/answer examples and adds them
// to the prompt as durable few-shot guidance.
type FewShotSelector struct {
	// Asset selects the prompt kind/name. Version and Digest are ignored;
	// evaluation always guards the current latest base.
	Asset       assets.Ref
	MaxExamples int
}

func (o FewShotSelector) Name() string { return "fewshot_selector" }

func (o FewShotSelector) Propose(ctx context.Context, in ProposeInput) ([]Candidate, error) {
	positive := positiveSignals(in.Signals)
	if len(positive) == 0 {
		return nil, nil
	}
	max := o.MaxExamples
	if max <= 0 {
		max = 3
	}
	examples := successfulExamples(positive, in.Trajectories, max)
	if len(examples) == 0 {
		return nil, nil
	}
	ref := o.Asset
	if ref.Kind == "" {
		ref.Kind = "prompt"
	}
	if ref.Name == "" {
		ref.Name = DefaultPromptName(in.Agent)
	}
	return []Candidate{{
		Optimizer: o.Name(),
		Asset:     assets.Ref{Kind: ref.Kind, Name: ref.Name, Version: ref.Version, Digest: ref.Digest},
		Patch:     assets.Patch{Operations: []assets.PatchOperation{{Op: assets.PatchUpsertSection, Section: "Validated examples", Text: strings.Join(examples, "\n\n")}}},
		Reason:    fmt.Sprintf("selected %d successful examples", len(examples)),
		Signals:   signalIDs(positive),
	}}, nil
}

func truncateRunes(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max]) + "…"
}

func fallbackNote(fallback bool) string {
	if fallback {
		return "; model unavailable, deterministic guidance used"
	}
	return ""
}

func assetText(m map[string]assets.Asset, kind, name string) string {
	a, ok := m[AssetKey(kind, name)]
	if !ok {
		return ""
	}
	return string(a.Data)
}

func positiveSignals(signals []Signal) []Signal {
	var out []Signal
	for _, s := range signals {
		if s.Kind == SignalPositive {
			out = append(out, s)
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Weight != out[j].Weight {
			return out[i].Weight > out[j].Weight
		}
		return out[i].Time.Before(out[j].Time)
	})
	return out
}

func signalIDs(signals []Signal) []string {
	out := make([]string, 0, len(signals))
	seen := map[string]bool{}
	for _, s := range signals {
		id := s.Thread + ":" + s.Entry + ":" + s.Kind
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out
}

func deterministicGuidance(signals []Signal) string {
	lessons := map[string]bool{}
	for _, s := range signals {
		tool := ""
		if s.Tool != "" {
			tool = " for " + s.Tool
		}
		switch s.Kind {
		case SignalTrainFeedback:
			text := strings.Join(strings.Fields(s.Text), " ")
			text = truncateRunes(text, 500)
			if text != "" {
				lessons["- "+text] = true
			}
		case SignalApprovalRejected:
			lessons["- Before a consequential tool call"+tool+", validate the parameters and make the intended effect clear to the approver."] = true
		case SignalToolError:
			lessons["- Validate preconditions and parameters before calling the tool"+tool+"; when it fails, state the failure and choose a recovery instead of retrying blindly."] = true
		default:
			lessons["- Do not guess when evidence is missing; state the uncertainty, use available sources, and keep the answer scoped to the user request."] = true
		}
	}
	keys := make([]string, 0, len(lessons))
	for lesson := range lessons {
		keys = append(keys, lesson)
	}
	sort.Strings(keys)
	return "Apply these lessons before answering or calling tools:\n" + strings.Join(keys, "\n")
}

func deterministicToolGuidance(tool string, signals []Signal) string {
	rejected := false
	failed := false
	for _, s := range signals {
		switch s.Kind {
		case SignalApprovalRejected:
			rejected = true
		case SignalToolError:
			failed = true
		}
	}
	var lines []string
	if rejected {
		lines = append(lines, "- Explain the intended effect and validate consequential parameters before calling this tool.")
	}
	if failed {
		lines = append(lines, "- Check required inputs, paths, permissions and preconditions before calling this tool; do not retry the same failing input unchanged.")
	}
	if len(lines) == 0 {
		lines = append(lines, "- Validate inputs against the tool contract before calling this tool.")
	}
	return "Before calling " + tool + ", apply these failure lessons:\n" + strings.Join(lines, "\n")
}

func bulletSignals(signals []Signal) string {
	var b strings.Builder
	limit := len(signals)
	if limit > 8 {
		limit = 8
	}
	for _, s := range signals[:limit] {
		text := strings.Join(strings.Fields(s.Text), " ")
		text = truncateRunes(text, 240)
		if text == "" {
			text = s.Kind
		}
		fmt.Fprintf(&b, "- %s", text)
		if s.Tool != "" {
			fmt.Fprintf(&b, " (tool: %s)", s.Tool)
		}
		b.WriteByte('\n')
	}
	return strings.TrimRight(b.String(), "\n")
}

func promptRewriteInput(base string, signals []Signal) string {
	return "Current prompt:\n" + base + "\n\nFailure evidence:\n" + bulletSignals(signals)
}

func toolRewriteInput(tool, base string, signals []Signal) string {
	return "Tool: " + tool + "\nCurrent description:\n" + base + "\n\nFailure evidence:\n" + bulletSignals(signals)
}

func askModel(ctx context.Context, m model.Model, system, input string) (string, error) {
	stream, err := m.Stream(ctx, &model.Request{System: system, MaxOutputTokens: 1024, Messages: []schema.Message{{Role: schema.RoleUser, Content: []schema.Block{{Type: schema.BlockText, Text: input}}}}})
	if err != nil {
		return "", err
	}
	msg, err := model.Collect(stream, nil)
	if err != nil {
		return "", err
	}
	return schema.Text(msg.Content), nil
}

// successfulExamples extracts the latest user input and later assistant text
// around each positive signal. Entries not present in the trajectory are
// skipped rather than guessed.
func successfulExamples(signals []Signal, trajectories map[string][]log.Entry, max int) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range signals {
		if len(out) >= max {
			break
		}
		entries := trajectories[s.Thread]
		if len(entries) == 0 || seen[s.Thread] {
			continue
		}
		if s.Entry != "" {
			end := -1
			for i, entry := range entries {
				if entry.ID == s.Entry {
					end = i + 1
					break
				}
			}
			if end < 0 {
				continue
			}
			entries = entries[:end]
		}
		example := extractExample(entries)
		if example == "" {
			continue
		}
		seen[s.Thread] = true
		out = append(out, example)
	}
	return out
}

func extractExample(entries []log.Entry) string {
	msgs := make([]schema.Message, 0, len(entries))
	for _, e := range entries {
		if !log.Message.Is(e) {
			continue
		}
		msg, err := log.Message.Decode(e)
		if err == nil {
			msgs = append(msgs, msg)
		}
	}
	c, err := captureTextExample(msgs)
	if err != "" {
		return ""
	}
	return c
}

func captureTextExample(msgs []schema.Message) (out string, errText string) {
	user := -1
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Role == schema.RoleUser && strings.TrimSpace(schema.Text(msgs[i].Content)) != "" {
			user = i
			break
		}
	}
	if user < 0 {
		return "", "no user"
	}
	for i := len(msgs) - 1; i > user; i-- {
		if msgs[i].Role == schema.RoleAssistant && strings.TrimSpace(schema.Text(msgs[i].Content)) != "" {
			q := strings.TrimSpace(schema.Text(msgs[user].Content))
			a := strings.TrimSpace(schema.Text(msgs[i].Content))
			q = truncateRunes(q, 1000)
			a = truncateRunes(a, 1500)
			return "User: " + q + "\nAssistant: " + a, ""
		}
	}
	return "", "no answer"
}
