package harness

import (
	"fmt"
	"sort"
	"strings"
)

// Summarize renders results as a Markdown report: overall and per-split
// pass rates (infra errors excluded from the denominator and listed
// separately), per-task rows and failure details.
func Summarize(results []Result) string {
	var b strings.Builder
	model := ""
	if len(results) > 0 {
		model = results[0].Model
	}
	fmt.Fprintf(&b, "# Coding eval results\n\nmodel: `%s`  attempts: %d\n\n", model, len(results))

	type agg struct {
		pass, graded, infra, turns int
		in, out                    int64
		wall                       float64
		unknown                    bool
	}
	groups := map[string]*agg{}
	add := func(key string, r Result) {
		a := groups[key]
		if a == nil {
			a = &agg{}
			groups[key] = a
		}
		if r.InfraError != "" {
			a.infra++
			return
		}
		a.graded++
		if r.Pass {
			a.pass++
		}
		a.turns += r.Turns
		a.in += r.Usage.InputTokens + r.Usage.CacheReadTokens + r.Usage.CacheWriteTokens
		a.out += r.Usage.OutputTokens
		a.wall += r.WallSec
		if !r.Usage.Known {
			a.unknown = true
		}
	}
	for _, r := range results {
		add("all", r)
		add("split:"+r.Split, r)
		add("category:"+r.Category, r)
	}
	keys := make([]string, 0, len(groups))
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i] == "all" {
			return true
		}
		if keys[j] == "all" {
			return false
		}
		return keys[i] < keys[j]
	})
	b.WriteString("| group | pass | graded | infra errors | mean turns | mean input tok | mean output tok | mean wall s |\n|---|---|---|---|---|---|---|---|\n")
	for _, k := range keys {
		a := groups[k]
		mean := func(x float64) string {
			if a.graded == 0 {
				return "-"
			}
			return fmt.Sprintf("%.1f", x/float64(a.graded))
		}
		tok := func(x int64) string {
			if a.unknown {
				return mean(float64(x)) + "*"
			}
			return mean(float64(x))
		}
		rate := "-"
		if a.graded > 0 {
			rate = fmt.Sprintf("%d/%d (%.0f%%)", a.pass, a.graded, 100*float64(a.pass)/float64(a.graded))
		}
		fmt.Fprintf(&b, "| %s | %s | %d | %d | %s | %s | %s | %s |\n", k, rate, a.graded, a.infra,
			mean(float64(a.turns)), tok(a.in), tok(a.out), mean(a.wall))
	}
	b.WriteString("\n`*` = some attempts reported unknown usage (counted as 0 here, so the mean is a lower bound).\n\n")

	b.WriteString("## Attempts\n\n| task | attempt | pass | run status | turns | tool calls (failed) | wall s | note |\n|---|---|---|---|---|---|---|---|\n")
	for _, r := range results {
		calls := 0
		for _, n := range r.ToolCalls {
			calls += n
		}
		note := r.InfraError
		if note == "" && r.ErrorCode != "" {
			note = r.ErrorCode
		}
		pass := "FAIL"
		switch {
		case r.InfraError != "":
			pass = "infra"
		case r.Pass:
			pass = "PASS"
		}
		fmt.Fprintf(&b, "| %s | %d | %s | %s | %d | %d (%d) | %.0f | %s |\n",
			r.ID, r.Attempt, pass, r.RunStatus, r.Turns, calls, r.FailedToolCalls, r.WallSec, strings.ReplaceAll(note, "|", "/"))
	}
	var failed []Result
	for _, r := range results {
		if !r.Pass {
			failed = append(failed, r)
		}
	}
	if len(failed) > 0 {
		b.WriteString("\n## Failure details\n")
		for _, r := range failed {
			fmt.Fprintf(&b, "\n### %s (attempt %d)\n\n```\n%s\n```\n", r.ID, r.Attempt, r.GradeOutput)
			if r.ErrorMessage != "" {
				fmt.Fprintf(&b, "run error: %s: %s\n", r.ErrorCode, r.ErrorMessage)
			}
		}
	}
	return b.String()
}
