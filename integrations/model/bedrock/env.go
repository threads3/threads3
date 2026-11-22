package bedrock

import (
	"bufio"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/schema"
)

// DefaultModel is used when no model is named.
const DefaultModel = "us.anthropic.claude-sonnet-4-5-20250929-v1:0"

// FromEnv builds a model from AWS_REGION (or AWS_DEFAULT_REGION, default
// us-east-1), a Bedrock API key in AWS_BEARER_TOKEN_BEDROCK, else
// AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN, else the
// shared credentials file (AWS_SHARED_CREDENTIALS_FILE or
// ~/.aws/credentials, profile AWS_PROFILE or default); BEDROCK_ENDPOINT
// and BEDROCK_MAX_CONTEXT override the endpoint and window. Credentials
// are read once: temporary ones need a new model when they expire.
func FromEnv(getenv func(string) string, modelName string) (model.Model, error) {
	return FromEnvWith(getenv, modelName, nil)
}

// FromEnvWith is FromEnv sending every request through client (nil =
// http.DefaultClient).
func FromEnvWith(getenv func(string) string, modelName string, client *http.Client) (model.Model, error) {
	cfg := Config{Model: modelName, Region: cmpOr(getenv("AWS_REGION"), getenv("AWS_DEFAULT_REGION")),
		Endpoint: getenv("BEDROCK_ENDPOINT"), BearerToken: getenv("AWS_BEARER_TOKEN_BEDROCK"), HTTPClient: client}
	if cfg.Model == "" {
		cfg.Model = DefaultModel
	}
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	cfg.MaxContext, _ = strconv.Atoi(getenv("BEDROCK_MAX_CONTEXT"))
	if cfg.BearerToken == "" {
		cfg.Credentials = Credentials{getenv("AWS_ACCESS_KEY_ID"), getenv("AWS_SECRET_ACCESS_KEY"), getenv("AWS_SESSION_TOKEN")}
		if cfg.Credentials.AccessKeyID == "" || cfg.Credentials.SecretAccessKey == "" {
			c, ok := sharedCredentials(getenv)
			if !ok {
				return nil, schema.Errorf(schema.CodeInvalidInput, "bedrock: no AWS credentials (AWS_BEARER_TOKEN_BEDROCK, AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY or ~/.aws/credentials)")
			}
			cfg.Credentials = c
		}
	}
	return New(cfg), nil
}

// sharedCredentials reads static keys of a profile from the shared
// credentials file.
func sharedCredentials(getenv func(string) string) (Credentials, bool) {
	path := getenv("AWS_SHARED_CREDENTIALS_FILE")
	if path == "" {
		home := getenv("HOME")
		if home == "" {
			home = getenv("USERPROFILE")
		}
		if home == "" {
			return Credentials{}, false
		}
		path = filepath.Join(home, ".aws", "credentials")
	}
	f, err := os.Open(path)
	if err != nil {
		return Credentials{}, false
	}
	defer f.Close()
	profile := cmpOr(getenv("AWS_PROFILE"), "default")
	var c Credentials
	in := false
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || line[0] == '#' || line[0] == ';' {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			in = strings.TrimSpace(line[1:len(line)-1]) == profile
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !in || !ok {
			continue
		}
		switch strings.TrimSpace(k) {
		case "aws_access_key_id":
			c.AccessKeyID = strings.TrimSpace(v)
		case "aws_secret_access_key":
			c.SecretAccessKey = strings.TrimSpace(v)
		case "aws_session_token":
			c.SessionToken = strings.TrimSpace(v)
		}
	}
	return c, c.AccessKeyID != "" && c.SecretAccessKey != ""
}
