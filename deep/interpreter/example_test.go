package interpreter_test

import (
	"context"
	"fmt"

	"github.com/threads3/threads3/deep"
	"github.com/threads3/threads3/deep/interpreter"
	"github.com/threads3/threads3/integrations/model/fake"
	"github.com/threads3/threads3/tool"
)

// The model writes a script that calls a tool in a loop; only the
// script's result enters the conversation.
func ExampleNew() {
	price := tool.ReadOnly("price", "Price of a product", func(ctx context.Context, in struct {
		SKU string `json:"sku"`
	}) (string, error) {
		return map[string]string{"a": "3", "b": "4"}[in.SKU], nil
	})
	m := fake.Script(
		fake.Call("eval", map[string]any{"code": "let sum = 0; for (const sku of ['a', 'b']) sum += Number(await tools.price({sku})); return sum"}),
		fake.Reply("The basket costs 7."),
	)
	a, err := deep.New(m, deep.InMemory(), deep.WithTools(price),
		deep.WithInterpreter(interpreter.New(interpreter.Config{Tools: []string{"price"}})))
	if err != nil {
		panic(err)
	}
	defer a.Close()
	res, _ := a.Chat(context.Background(), "", "What does the basket cost?")
	fmt.Println(res.Text())
	// Output: The basket costs 7.
}
