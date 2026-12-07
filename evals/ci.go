package evals

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
)

// CIConfig is the .threads3/evals.yaml format.
type CIConfig struct {
	Suites []SuiteConfig `yaml:"suites"`
}

// SuiteConfig configures one CI evaluation suite. Target is a shell command
// (or cmd:<command>) receiving the case input on stdin and printing the
// answer on stdout; Go callers can use the richer Target API directly.
type SuiteConfig struct {
	Dataset     string            `yaml:"dataset"`
	Target      string            `yaml:"target"`
	Evaluators  []string          `yaml:"evaluators"`
	Gate        Gate              `yaml:"gate"`
	Concurrency int               `yaml:"concurrency,omitempty"`
	Repeats     int               `yaml:"repeats,omitempty"`
	Baseline    string            `yaml:"baseline,omitempty"`
	Output      string            `yaml:"output,omitempty"`
	JudgeModel  string            `yaml:"judge_model,omitempty"`
	JudgeRule   string            `yaml:"judge_criteria,omitempty"`
	Metadata    map[string]string `yaml:"metadata,omitempty"`
}

// Gate is a CI acceptance threshold.
type Gate struct {
	MinScore       float64 `yaml:"min_score" json:"min_score"`
	MaxRegressions int     `yaml:"max_regressions" json:"max_regressions"`
	MaxCostUSD     float64 `yaml:"max_cost_usd" json:"max_cost_usd"`
	MaxLatencyMS   int64   `yaml:"max_latency_ms,omitempty" json:"max_latency_ms,omitempty"`
}

// LoadCIConfig reads a YAML CI config.
func LoadCIConfig(path string) (CIConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return CIConfig{}, err
	}
	var cfg CIConfig
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return CIConfig{}, err
	}
	if len(cfg.Suites) == 0 {
		return CIConfig{}, errors.New("evals: config has no suites")
	}
	for i, suite := range cfg.Suites {
		if strings.TrimSpace(suite.Dataset) == "" {
			return CIConfig{}, fmt.Errorf("evals: suite %d has no dataset", i+1)
		}
		if strings.TrimSpace(suite.Target) == "" {
			return CIConfig{}, fmt.Errorf("evals: suite %d has no target", i+1)
		}
	}
	return cfg, nil
}

// CommandTarget returns a target that runs command once per input. The
// input is written to stdin and stdout becomes the answer. It is intended
// for repository-local CI adapters; commands are part of the trusted CI
// configuration.
func CommandTarget(command string) Target {
	return commandTargetWithTimeout(command, 2*time.Minute)
}

func commandTargetWithTimeout(command string, timeout time.Duration) Target {
	command = strings.TrimSpace(strings.TrimPrefix(command, "cmd:"))
	if command == "" {
		return TargetFunc(func(context.Context, string) (string, error) { return "", errors.New("empty command target") })
	}
	send := func(ctx context.Context, input string) (Result, error) {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		var cmd *exec.Cmd
		if runtime.GOOS == "windows" {
			cmd = exec.CommandContext(ctx, "cmd", "/C", command)
		} else {
			cmd = exec.CommandContext(ctx, "sh", "-c", command)
		}
		configureCommandTree(cmd)
		cmd.Stdin = strings.NewReader(input)
		stdoutFile, cleanupOut, err := commandOutputFile()
		if err != nil {
			return Result{}, err
		}
		defer cleanupOut()
		stderrFile, cleanupErr, err := commandOutputFile()
		if err != nil {
			return Result{}, err
		}
		defer cleanupErr()
		cmd.Stdout = stdoutFile
		cmd.Stderr = stderrFile
		runErr := cmd.Run()
		stdout, outErr := os.ReadFile(stdoutFile.Name())
		stderr, errErr := os.ReadFile(stderrFile.Name())
		if runErr != nil {
			msg := strings.TrimSpace(string(stderr))
			if errErr != nil || msg == "" {
				msg = runErr.Error()
			}
			return Result{}, errors.New(msg)
		}
		if outErr != nil {
			return Result{}, outErr
		}
		text := strings.TrimSpace(string(stdout))
		var out Result
		if strings.HasPrefix(text, "{") && json.Unmarshal([]byte(text), &out) == nil && (out.Text != "" || len(out.Output) != 0 || len(out.ToolCalls) != 0 || out.CostKnown) {
			return out, nil
		}
		return Result{Text: text}, nil
	}
	return commandTarget{send: send}
}

func commandOutputFile() (*os.File, func(), error) {
	f, err := os.CreateTemp("", "threads3-eval-command-*")
	if err != nil {
		return nil, nil, err
	}
	cleanup := func() {
		name := f.Name()
		_ = f.Close()
		_ = os.Remove(name)
	}
	return f, cleanup, nil
}

type commandTarget struct {
	send func(context.Context, string) (Result, error)
}

func (t commandTarget) NewSession(context.Context) (Session, error) {
	return funcSession{send: t.send}, nil
}

// CheckGate validates exp against gate. Baseline is required only when
// MaxRegressions is nonnegative and a baseline experiment is supplied by
// the suite; nil baseline means regression checking is skipped.
func CheckGate(exp Experiment, gate Gate, baseline *Experiment) error {
	var problems []string
	if exp.Summary.Errors != 0 {
		problems = append(problems, fmt.Sprintf("%d target errors", exp.Summary.Errors))
	}
	if gate.MinScore != 0 && exp.Summary.MeanScore < gate.MinScore {
		problems = append(problems, fmt.Sprintf("mean score %.3f below %.3f", exp.Summary.MeanScore, gate.MinScore))
	}
	if gate.MaxCostUSD != 0 {
		if !exp.Summary.CostKnown {
			problems = append(problems, "cost unknown")
		} else if exp.Summary.TotalCostUSD > gate.MaxCostUSD {
			problems = append(problems, fmt.Sprintf("cost $%.6f above $%.6f", exp.Summary.TotalCostUSD, gate.MaxCostUSD))
		}
	}
	if gate.MaxLatencyMS != 0 && exp.Summary.LatencyP95MS > gate.MaxLatencyMS {
		problems = append(problems, fmt.Sprintf("latency p95 %dms above %dms", exp.Summary.LatencyP95MS, gate.MaxLatencyMS))
	}
	if baseline != nil && gate.MaxRegressions >= 0 {
		cmp := Compare(*baseline, exp)
		if len(cmp.Regressed) > gate.MaxRegressions {
			problems = append(problems, fmt.Sprintf("%d regressions above %d", len(cmp.Regressed), gate.MaxRegressions))
		}
	}
	if len(problems) != 0 {
		return errors.New(strings.Join(problems, "; "))
	}
	return nil
}
