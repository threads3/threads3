package kernel

import (
	"fmt"
	"strings"
)

// Mermaid renders the graph's topology as a Mermaid flowchart definition
// (`graph TD`): solid edges are static, dashed edges are conditional
// routes, and `((send))` marks a dynamic fan-out (AddSendEdges; its
// targets are chosen at run time). Paste it into a ```mermaid block or
// mermaid.live. LangGraph's equivalent is graph.get_graph().draw_mermaid.
func (g *Graph) Mermaid() string {
	var b strings.Builder
	b.WriteString("graph TD\n")
	b.WriteString("\t__start__([START])\n")
	for _, n := range g.order {
		fmt.Fprintf(&b, "\t%s[%s]\n", mid(n), n)
	}
	b.WriteString("\t__end__([END])\n")
	for _, from := range g.sources() {
		for _, to := range g.edges[from] {
			fmt.Fprintf(&b, "\t%s --> %s\n", mid(from), mid(to))
		}
		for _, br := range g.branches[from] {
			if br.send != nil {
				fmt.Fprintf(&b, "\t%s -.->|send| %s_send((send))\n", mid(from), mid(from))
				continue
			}
			for _, to := range br.targets {
				fmt.Fprintf(&b, "\t%s -.-> %s\n", mid(from), mid(to))
			}
		}
	}
	return b.String()
}

// sources lists the edge sources in declaration order (START first, then
// nodes in AddNode order, then anything left).
func (g *Graph) sources() []string {
	var out []string
	seen := map[string]bool{}
	for _, n := range append([]string{START}, g.order...) {
		seen[n] = true
		out = append(out, n)
	}
	for from := range g.edges {
		if !seen[from] {
			seen[from] = true
			out = append(out, from)
		}
	}
	for from := range g.branches {
		if !seen[from] {
			seen[from] = true
			out = append(out, from)
		}
	}
	return out
}

// mid is a Mermaid node id: the reserved names get friendly ids, node
// names keep theirs (Mermaid ids tolerate letters, digits and _).
func mid(name string) string {
	switch name {
	case START:
		return "__start__"
	case END:
		return "__end__"
	default:
		return name
	}
}

// Mermaid renders the compiled graph; see Graph.Mermaid.
func (r *Runnable) Mermaid() string { return r.g.Mermaid() }

// Topology is the graph's structure for tools that draw it (the
// inspector): nodes in declaration order between START and END, and edges
// — static, conditional (a route's possible targets) or send (a dynamic
// fan-out; To is "" unless AddSendEdges declared its targets).
type Topology struct {
	Nodes []string       `json:"nodes"`
	Edges []TopologyEdge `json:"edges"`
}

// TopologyEdge is one edge of a Topology.
type TopologyEdge struct {
	From string `json:"from"`
	To   string `json:"to,omitempty"`
	Kind string `json:"kind"` // static | conditional | send
}

// Topology returns the graph's structure (START and END included as nodes).
func (g *Graph) Topology() Topology {
	t := Topology{Nodes: append(append([]string{START}, g.order...), END)}
	for _, from := range g.sources() {
		for _, to := range g.edges[from] {
			t.Edges = append(t.Edges, TopologyEdge{From: from, To: to, Kind: "static"})
		}
		for _, br := range g.branches[from] {
			if br.send != nil {
				if len(br.targets) == 0 {
					t.Edges = append(t.Edges, TopologyEdge{From: from, Kind: "send"})
				}
				for _, to := range br.targets {
					t.Edges = append(t.Edges, TopologyEdge{From: from, To: to, Kind: "send"})
				}
				continue
			}
			for _, to := range br.targets {
				t.Edges = append(t.Edges, TopologyEdge{From: from, To: to, Kind: "conditional"})
			}
		}
	}
	return t
}

// Topology returns the compiled graph's structure; see Graph.Topology.
func (r *Runnable) Topology() Topology { return r.g.Topology() }
