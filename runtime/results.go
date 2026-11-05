package runtime

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"regexp"
	"strings"

	"github.com/threads3/framework/blob"
	"github.com/threads3/framework/store"
	"github.com/threads3/framework/tool"
	"github.com/threads3/framework/tools/coding"
)

// ResultsPrefix is where offloaded tool output appears to the file tools
// when Config.ResultsMount is set (design 21 T3: large results through the
// file backend; the blob store stays underneath and read_blob keeps
// working).
const ResultsPrefix = "/results/"

// resultFileMax bounds one offloaded result read through the file tools.
const resultFileMax = 32 << 20

var blobRefRe = regexp.MustCompile(`blob:sha256:[0-9a-f]{64}`)

// ResultFiles is a read-only coding.Backend over the blob store: file
// "<sha256>.txt" is blob "blob:sha256:<sha256>", readable by the runs of
// the task that registered it (same rule as read_blob). Listing shows
// the refs named in the task's tool results.
func ResultFiles(st store.Store, blobs blob.Store) coding.Backend {
	return resultFiles{st, blobs}
}

// ResultsMount mounts ResultFiles at ResultsPrefix.
func ResultsMount(st store.Store, blobs blob.Store) coding.Mount {
	return coding.Mount{Prefix: ResultsPrefix, Backend: ResultFiles(st, blobs)}
}

type resultFiles struct {
	st    store.Store
	blobs blob.Store
}

func (r resultFiles) read(ctx context.Context, fn func(store.Tx) error) error {
	if rt, ok := r.st.(readTransactor); ok {
		return rt.Read(ctx, fn)
	}
	return r.st.Transact(ctx, fn)
}

func refOf(name string) (string, bool) {
	h, ok := strings.CutSuffix(name, ".txt")
	ref := blob.Prefix + h
	return ref, ok && blobRefRe.MatchString(ref) && len(ref) == len(blob.Prefix)+64
}

func (r resultFiles) Read(ctx context.Context, c tool.Call, name string) ([]byte, error) {
	ref, ok := refOf(name)
	if !ok {
		return nil, fs.ErrNotExist
	}
	var allowed bool
	if err := r.read(ctx, func(tx store.Tx) error {
		var err error
		allowed, err = tx.BlobRefs().HasForTask(ctx, c.Scope, c.RunID, ref)
		return err
	}); err != nil {
		return nil, err
	}
	if !allowed {
		return nil, fs.ErrNotExist
	}
	if n, err := r.blobs.Stat(ref); err == nil && n > resultFileMax {
		return nil, fmt.Errorf("result is %d bytes (over %d MiB): page it with read_blob", n, resultFileMax>>20)
	}
	rc, err := r.blobs.Open(ref)
	if err != nil {
		return nil, fs.ErrNotExist
	}
	defer rc.Close()
	return io.ReadAll(io.LimitReader(rc, resultFileMax))
}

func (resultFiles) Update(context.Context, tool.Call, string, func([]byte, bool) ([]byte, error)) error {
	return fmt.Errorf("%s is read-only (offloaded tool output)", ResultsPrefix)
}

func (r resultFiles) List(ctx context.Context, c tool.Call, prefix string) ([]coding.File, error) {
	seen := map[string]bool{}
	var out []coding.File
	err := r.read(ctx, func(tx store.Tx) error {
		run, err := tx.Runs().Get(ctx, c.Scope, c.RunID)
		if err != nil {
			return err
		}
		runs, err := tx.Runs().ListByTask(ctx, c.Scope, run.TaskID)
		if err != nil {
			return err
		}
		for _, rr := range runs {
			calls, err := tx.Calls().ListByRun(ctx, c.Scope, rr.ID)
			if err != nil {
				return err
			}
			for _, cl := range calls {
				if cl.Result == nil {
					continue
				}
				for _, b := range cl.Result.Content {
					for _, ref := range blobRefRe.FindAllString(b.Text, -1) {
						name := strings.TrimPrefix(ref, blob.Prefix) + ".txt"
						if seen[ref] || !strings.HasPrefix(name, prefix) {
							continue
						}
						seen[ref] = true
						if ok, err := tx.BlobRefs().HasForTask(ctx, c.Scope, c.RunID, ref); err != nil || !ok {
							continue
						}
						n, _ := r.blobs.Stat(ref)
						out = append(out, coding.File{Name: name, Size: n})
					}
				}
			}
		}
		return nil
	})
	return out, err
}
