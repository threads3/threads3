package checkpoint_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	"github.com/threads3/threads3/kernel/checkpoint"
)

func ExampleEncrypted() {
	key := bytes.Repeat([]byte{1}, 32)
	saver, err := checkpoint.Encrypted(checkpoint.NewMemory(), key)
	if err != nil {
		panic(err)
	}
	ctx := context.Background()
	_ = saver.Put(ctx, checkpoint.Checkpoint{
		ThreadID: "t1",
		ID:       "cp1",
		Values:   map[string]json.RawMessage{"note": json.RawMessage(`"secret"`)},
	})
	cp, _ := saver.Get(ctx, "t1", "cp1")
	fmt.Println(string(cp.Values["note"]))
	// Output:
	// "secret"
}
