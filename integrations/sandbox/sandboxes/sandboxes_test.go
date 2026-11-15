package sandboxes

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/threads3/framework/remote"
	"github.com/threads3/framework/tool"
)

func TestRoutes(t *testing.T) {
	routes, closeAll := Routes(func(k string) string {
		return map[string]string{"DAYTONA_API_KEY": "k", "DAYTONA_API_URL": "http://127.0.0.1:1/api"}[k]
	}, Options{})
	defer closeAll()
	byEnv := map[string]remote.Route{}
	for _, r := range routes {
		byEnv[r.Prefix] = r
	}
	if len(byEnv) != 4 || byEnv["daytona"].Exec == nil || byEnv["e2b"].Exec != nil || byEnv["docker"].Exec != nil || byEnv["runloop"].Exec != nil {
		t.Fatalf("routes: %+v", routes)
	}
	r := remote.Router{Routes: routes}
	res, err := r.Execute(context.Background(), "s", "runloop:net", tool.Spec{Name: "bash"}, tool.Call{Input: json.RawMessage(`{"command":"true"}`)})
	if err != nil || !res.IsError || !strings.Contains(res.Content[0].Text, "RUNLOOP_API_KEY") {
		t.Fatalf("missing provider: %+v %v", res, err)
	}
}
