// Package router implements virtual models that pick a concrete model for
// each request. Capability, modality and context requirements are filters;
// cost only orders the surviving candidates. Failover is limited to
// failures before the first stream event, so a partially emitted reply is
// never silently duplicated.
package router

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/threads3/threads3/internal/tokens"
	"github.com/threads3/threads3/model"
	"github.com/threads3/threads3/model/catalog"
	"github.com/threads3/threads3/schema"
)

// Router picks a concrete model for one request.
type Router interface {
	Pick(ctx context.Context, req *model.Request) (model.Model, error)
}

// Func adapts a function to Router.
type Func func(ctx context.Context, req *model.Request) (model.Model, error)

// Pick implements Router.
func (f Func) Pick(ctx context.Context, req *model.Request) (model.Model, error) {
	return f(ctx, req)
}

// Resolver opens a catalog/provider spec. It normally delegates to the
// host's provider registry.
type Resolver func(ctx context.Context, spec string) (model.Model, error)

// Preference orders capable candidates.
type Preference int

const (
	// PreferCost sorts by the estimated cost of this request, cheapest first.
	PreferCost Preference = iota
	// PreferFirst preserves the configured candidate order.
	PreferFirst
)

// Pool is a catalog-aware candidate router. Candidates that cannot serve
// the request's media, tools, structured output, thinking or estimated
// context are filtered out. Surviving candidates are wrapped in failover
// order, so Pick returns one model value even when several backups exist.
type Pool struct {
	Catalog    catalog.Catalog
	Candidates []string
	Resolve    Resolver
	Preference Preference
	// SkipResolutionErrors ignores candidates whose provider is not
	// configured. It is appropriate for convenience virtual models such as
	// auto:cheap; application-defined pools normally leave it false.
	SkipResolutionErrors bool
}

type candidate struct {
	spec  string
	model model.Model
	entry catalog.Model
	cost  float64
	price bool
	order int
	why   string
}

func estimateRequest(req *model.Request) int64 {
	if req == nil {
		return 0
	}
	n := tokens.Text(req.System) + tokens.Messages(req.Messages)
	for _, t := range req.Tools {
		n += tokens.Tool(t.Name, t.Description, t.InputSchema)
	}
	return n
}

func costScore(entry catalog.Model, input int64, req *model.Request) (float64, bool) {
	output := int64(1024)
	if req != nil && req.MaxOutputTokens > 0 {
		output = int64(req.MaxOutputTokens)
	}
	return entry.Cost(schemaUsage(input, output))
}

func schemaUsage(input, output int64) schema.Usage {
	return schema.Usage{InputTokens: input, OutputTokens: output, Known: true}
}

// Pick implements Router.
func (p Pool) Pick(ctx context.Context, req *model.Request) (model.Model, error) {
	if p.Resolve == nil {
		return nil, errors.New("router: nil resolver")
	}
	cat := p.Catalog
	if cat == nil {
		cat = catalog.DefaultCatalog()
	}
	est := estimateRequest(req)
	cs := make([]candidate, 0, len(p.Candidates))
	var errs []error
	for i, spec := range p.Candidates {
		m, err := p.Resolve(ctx, spec)
		if err != nil {
			if p.SkipResolutionErrors {
				errs = append(errs, fmt.Errorf("%s: %w", spec, err))
				continue
			}
			return nil, fmt.Errorf("router: resolve %s: %w", spec, err)
		}
		entry, known := cat.Lookup(spec)
		if known {
			m = catalog.Constrain(m, entry)
		}
		why := model.Unusable(m, req, est)
		c := candidate{spec: spec, model: m, entry: entry, order: i, why: why}
		if why == "" {
			c.cost, c.price = costScore(entry, est, req)
		}
		cs = append(cs, c)
	}
	usable := make([]candidate, 0, len(cs))
	var reasons []string
	for _, c := range cs {
		if c.why == "" {
			usable = append(usable, c)
		} else {
			reasons = append(reasons, c.spec+": "+c.why)
		}
	}
	if len(usable) == 0 {
		if len(reasons) > 0 {
			return nil, fmt.Errorf("router: no candidate can serve request (%s)", strings.Join(reasons, "; "))
		}
		if len(errs) > 0 {
			return nil, fmt.Errorf("router: no candidate configured: %w", errors.Join(errs...))
		}
		return nil, errors.New("router: no candidates")
	}
	if p.Preference == PreferCost {
		slices.SortStableFunc(usable, func(a, b candidate) int {
			switch {
			case a.price && !b.price:
				return -1
			case !a.price && b.price:
				return 1
			case a.cost != b.cost:
				if a.cost < b.cost {
					return -1
				}
				return 1
			default:
				return a.order - b.order
			}
		})
	}
	models := make([]model.Model, 0, len(usable))
	for _, c := range usable {
		models = append(models, c.model)
	}
	if len(models) == 1 {
		return models[0], nil
	}
	return Failover(models...), nil
}

type failover struct {
	models []model.Model
}

func (f failover) Info() model.Info {
	if len(f.models) == 0 {
		return model.Info{}
	}
	return f.models[0].Info()
}

func (f failover) Capabilities() model.Capabilities {
	if len(f.models) == 0 {
		return model.Capabilities{}
	}
	caps := f.models[0].Capabilities()
	// A failover chain is a virtual ordered model: media and feature booleans
	// are the union because a later candidate may serve a request the primary
	// cannot. Context and output sizes deliberately remain the primary's
	// conservative values. Host context pipelines shape one request before the
	// chain runs; using a larger backup's window here could send the primary a
	// request it was never fitted for.
	for _, m := range f.models[1:] {
		c := m.Capabilities()
		caps.Tools = caps.Tools || c.Tools
		caps.ParallelTools = caps.ParallelTools || c.ParallelTools
		caps.Thinking = caps.Thinking || c.Thinking
		caps.Images = caps.Images || c.Images
		caps.Documents = caps.Documents || c.Documents
		caps.Audio = caps.Audio || c.Audio
		caps.Video = caps.Video || c.Video
		caps.StructuredOutput = caps.StructuredOutput || c.StructuredOutput
	}
	return caps
}

func (f failover) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	if len(f.models) == 0 {
		return nil, errors.New("router: empty failover model")
	}
	return &failoverStream{models: f.models, req: req, ctx: ctx}, nil
}

// Failover returns a model that tries the next candidate when opening or
// reading a stream fails before the first event. Once any event has been
// emitted, later errors are terminal for that stream.
func Failover(models ...model.Model) model.Model {
	return failover{models: slices.Clone(models)}
}

// joinedFailoverError preserves retryability when a permanent capability skip
// is joined with a later transient provider failure. errors.As inspects the
// first schema error in a joined chain, so without this wrapper a rate-limited
// backup could be hidden behind the skipped primary and become impossible to
// retry on resume.
func joinedFailoverError(errs []error) error {
	if len(errs) == 1 {
		return errs[0]
	}
	joined := errors.Join(errs...)
	for _, err := range errs {
		if schema.IsRetryable(err) {
			return schema.Wrap(joined, schema.CodeOf(err), "all failover candidates failed")
		}
	}
	return joined
}

type identityStream struct {
	model.Stream
	info model.Info
}

func (s identityStream) Recv() (model.StreamEvent, error) {
	ev, err := s.Stream.Recv()
	if err == nil && ev.Type == model.EventMessageDone && ev.Message != nil {
		if ev.Message.Provider == "" {
			ev.Message.Provider = s.info.Provider
		}
		if ev.Message.Model == "" {
			ev.Message.Model = s.info.Model
		}
	}
	return ev, err
}

type failoverStream struct {
	models []model.Model
	req    *model.Request
	ctx    context.Context
	index  int
	cur    model.Stream
	start  bool
	// errs accumulates every candidate failure, including both failed stream
	// opens and pre-first-event stream failures. A single failover chain can
	// interleave those cases: one vision candidate may open and then be rate
	// limited while later text-only candidates are capability-skipped. Keeping
	// one chain-wide error list is what lets the final failure preserve the
	// transient retryability instead of reporting only the last skip.
	errs []error
}

func (s *failoverStream) open() error {
	for s.index < len(s.models) {
		candidate := s.models[s.index]
		// Capability filtering must happen inside the chain as well as in Pool:
		// deep's unsupported-content middleware can only shape the request for the
		// virtual union, so a text-only primary must not receive an image merely
		// because an image-capable backup exists. Skipping before the network call
		// is also what makes that backup receive the still-attached media.
		if why := model.Unusable(candidate, s.req, estimateRequest(s.req)); why != "" {
			info := candidate.Info()
			s.errs = append(s.errs, schema.Errorf(schema.CodeCapabilityMissing, "%s:%s cannot serve request: %s", info.Provider, info.Model, why))
			s.index++
			continue
		}
		st, err := candidate.Stream(s.ctx, s.req)
		if err == nil {
			s.cur = identityStream{Stream: st, info: candidate.Info()}
			return nil
		}
		s.errs = append(s.errs, err)
		if !model.Fallbackable(err) {
			return err
		}
		s.index++
	}
	if len(s.errs) > 0 {
		return joinedFailoverError(s.errs)
	}
	return io.ErrUnexpectedEOF
}

func (s *failoverStream) Recv() (model.StreamEvent, error) {
	for {
		if s.cur == nil {
			if err := s.open(); err != nil {
				return model.StreamEvent{}, err
			}
		}
		ev, err := s.cur.Recv()
		if err == nil {
			s.start = true
			return ev, nil
		}
		if s.start {
			return model.StreamEvent{}, err
		}
		// Before the first event, a retryable error or an empty stream
		// (EOF) can safely fail over: nothing has been emitted.
		if err != io.EOF && !model.Fallbackable(err) {
			return model.StreamEvent{}, err
		}
		_ = s.cur.Close()
		s.cur = nil
		s.errs = append(s.errs, err)
		s.index++
		if s.index >= len(s.models) {
			return model.StreamEvent{}, joinedFailoverError(s.errs)
		}
	}
}

func (s *failoverStream) Close() error {
	if s.cur == nil {
		return nil
	}
	return s.cur.Close()
}

// Virtual is a named model backed by a Router.
type Virtual struct {
	info   model.Info
	caps   model.Capabilities
	router Router
}

// NewVirtual builds a virtual model. caps should describe the union the
// router is configured to serve; Pick still filters each concrete model.
func NewVirtual(info model.Info, caps model.Capabilities, r Router) *Virtual {
	return &Virtual{info: info, caps: caps, router: r}
}

// Info implements model.Model.
func (v *Virtual) Info() model.Info { return v.info }

// Capabilities implements model.Model.
func (v *Virtual) Capabilities() model.Capabilities { return v.caps }

// Stream picks a concrete model for this request and streams from it.
func (v *Virtual) Stream(ctx context.Context, req *model.Request) (model.Stream, error) {
	if v.router == nil {
		return nil, errors.New("router: nil router")
	}
	m, err := v.router.Pick(ctx, req)
	if err != nil {
		return nil, err
	}
	st, err := m.Stream(ctx, req)
	if err != nil {
		return nil, err
	}
	return identityStream{Stream: st, info: m.Info()}, nil
}
