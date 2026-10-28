package runtime

import (
	"context"

	"github.com/threads3/framework/agent"
	"github.com/threads3/framework/model"
	"github.com/threads3/framework/modelio"
	"github.com/threads3/framework/schema"
)

// modelIOCapture returns ctx with a raw-exchange capture when def's runs
// are recorded, else ctx and nil.
func (e *Engine) modelIOCapture(ctx context.Context, def agent.Definition) (context.Context, *model.Capture) {
	if e.cfg.ModelIO == nil || (e.cfg.RecordModelIO != nil && !e.cfg.RecordModelIO(def)) {
		return ctx, nil
	}
	c := &model.Capture{}
	return model.WithCapture(ctx, c), c
}

// saveModelIO stores the capture and emits model.io (best effort: a
// failing debug store never fails the run).
func (e *Engine) saveModelIO(scope, taskID, runID, kind, node, modelName string, c *model.Capture) {
	if c == nil {
		return
	}
	atts := c.Attempts()
	if len(atts) == 0 {
		return
	}
	sum, err := e.cfg.ModelIO.Save(runID, modelName, atts)
	if err != nil {
		e.log.Warn("model io record failed", "run", runID, "err", err)
		return
	}
	sum.Kind, sum.Node = kind, node
	e.recordEvent(&schema.Event{Scope: scope, TaskID: taskID, RunID: runID, Type: schema.EventModelIO, Data: eventData(sum)})
}

// ModelIO returns a raw exchange record of a run visible in ctx's scope.
func (e *Engine) ModelIO(ctx context.Context, runID, id string) (*modelio.Exchange, error) {
	if e.cfg.ModelIO == nil {
		return nil, schema.Errorf(schema.CodeNotFound, "model io recording is off")
	}
	if _, err := e.Get(ctx, runID); err != nil {
		return nil, err
	}
	return e.cfg.ModelIO.Get(runID, id)
}
