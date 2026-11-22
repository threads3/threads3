package provider

import (
	"net/http"

	"github.com/threads3/threads3/integrations/model/azure"
	"github.com/threads3/threads3/integrations/model/bedrock"
	"github.com/threads3/threads3/integrations/model/vertex"
	"github.com/threads3/threads3/model"
)

// compatPreset is an OpenAI-compatible vendor with its own endpoint, key
// variable, default model and context window.
type compatPreset struct {
	name    string   // canonical provider name (Info().Provider)
	baseURL string   // default endpoint
	keys    []string // key variables, first set wins
	model   string   // default model
	context int      // default context window (tokens)
	// reasoning: assistant thinking goes back as reasoning_content (the
	// vendor's thinking mode needs it with tool calls)
	reasoning bool
}

// compatPresets by provider name (aliases included). Base URLs and model
// names from the vendors' documentation (2026-11); <NAME>_BASE_URL and
// "provider:model" override them, <NAME>_MAX_CONTEXT the window.
var compatPresets = map[string]compatPreset{}

// cloudProviders build through their own packages (cloud credentials).
var cloudProviders = map[string]func(getenv func(string) string, modelName string, client *http.Client) (model.Model, error){
	"azure":   azure.FromEnvWith,   // azure:<deployment>
	"vertex":  vertex.FromEnvWith,  // vertex:gemini-2.5-pro | vertex:claude-…@…
	"bedrock": bedrock.FromEnvWith, // bedrock:<model id or inference profile>
}

func init() {
	for name, f := range cloudProviders {
		RegisterWith(name, func(e Env) (model.Model, error) { return f(e.Getenv, e.Model, e.HTTPClient) })
	}
	for _, p := range []struct {
		aliases []string
		compatPreset
	}{
		{[]string{"deepseek"}, compatPreset{name: "deepseek", baseURL: "https://api.deepseek.com/v1",
			keys: []string{"DEEPSEEK_API_KEY"}, model: "deepseek-flash", context: 128000, reasoning: true}},
		{[]string{"qwen", "dashscope", "bailian"}, compatPreset{name: "qwen", baseURL: "https://dashscope.aliyuncs.com/compatible-mode/v1",
			keys: []string{"DASHSCOPE_API_KEY", "QWEN_API_KEY"}, model: "qwen-plus", context: 131072, reasoning: true}},
		{[]string{"kimi", "moonshot"}, compatPreset{name: "kimi", baseURL: "https://api.moonshot.cn/v1",
			keys: []string{"MOONSHOT_API_KEY", "KIMI_API_KEY"}, model: "kimi-k3.1-pro", context: 262144, reasoning: true}},
		{[]string{"glm", "zhipu", "zai", "bigmodel"}, compatPreset{name: "glm", baseURL: "https://open.bigmodel.cn/api/paas/v4",
			keys: []string{"ZAI_API_KEY", "ZHIPUAI_API_KEY", "GLM_API_KEY"}, model: "glm-5.3", context: 200000, reasoning: true}},
	} {
		for _, a := range p.aliases {
			compatPresets[a] = p.compatPreset
		}
	}
}
