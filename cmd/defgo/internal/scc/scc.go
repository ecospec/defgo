// Package scc analyzes Go declaration dependencies independently of OpenAPI.
package scc

import "slices"

type EdgeKind uint8

const (
	EdgeDirect EdgeKind = iota
	EdgeIndirection
	EdgeAlias
)

type Edge struct {
	To    string
	Kind  EdgeKind
	Label string
}
type EdgeKey struct{ From, To, Label string }
type Node struct {
	ID       string
	IsObject bool
	Edges    []Edge
}
type Result struct {
	SCCs            [][]string
	NodeSCC         map[string]int
	Recursive       map[string]bool
	PromoteEdges    map[EdgeKey]bool
	NonObjectCycles map[string]bool
	EagerOrder      []string
}

// Analyze ignores dangling targets. Declaration IDs must be unique. Output is
// stable under permutations of both input nodes and edges.
func Analyze(nodes []Node) Result {
	graph := make(map[string]Node, len(nodes))
	ids := make([]string, 0, len(nodes))
	for _, n := range nodes {
		graph[n.ID] = n
		ids = append(ids, n.ID)
	}
	slices.Sort(ids)
	r := Result{NodeSCC: map[string]int{}, Recursive: map[string]bool{}, PromoteEdges: map[EdgeKey]bool{}, NonObjectCycles: map[string]bool{}}
	r.SCCs = components(ids, graph, func(string, Edge) bool { return true })
	for i, c := range r.SCCs {
		for _, id := range c {
			r.NodeSCC[id] = i
			if len(c) > 1 {
				r.Recursive[id] = true
			}
			for _, e := range graph[id].Edges {
				if e.To == id {
					r.Recursive[id] = true
				}
			}
		}
	}
	// Analyze alias-only cycles separately: a larger SCC may also contain an
	// object, but that cannot legalize a smaller alias-only cycle inside it.
	aliases := components(ids, graph, func(from string, e Edge) bool {
		return !graph[from].IsObject && !graph[e.To].IsObject && e.Kind != EdgeIndirection
	})
	for _, c := range aliases {
		for _, id := range c {
			cyclic := len(c) > 1
			for _, e := range graph[id].Edges {
				if e.To == id && !graph[id].IsObject && e.Kind != EdgeIndirection {
					cyclic = true
				}
			}
			if cyclic {
				r.NonObjectCycles[id] = true
			}
		}
	}
	for _, id := range ids {
		for _, e := range graph[id].Edges {
			if _, ok := graph[e.To]; ok && e.Kind == EdgeDirect && r.Recursive[id] && r.NodeSCC[id] == r.NodeSCC[e.To] && !r.NonObjectCycles[id] {
				r.PromoteEdges[EdgeKey{id, e.To, e.Label}] = true
			}
		}
	}
	seen := map[string]bool{}
	var visit func(string)
	visit = func(id string) {
		if seen[id] {
			return
		}
		seen[id] = true
		deps := []string{}
		if !r.NonObjectCycles[id] {
			for _, e := range graph[id].Edges {
				if _, ok := graph[e.To]; ok && e.Kind != EdgeIndirection && !r.PromoteEdges[EdgeKey{id, e.To, e.Label}] {
					deps = append(deps, e.To)
				}
			}
		}
		slices.Sort(deps)
		for _, dep := range deps {
			visit(dep)
		}
		r.EagerOrder = append(r.EagerOrder, id)
	}
	for _, id := range ids {
		visit(id)
	}
	return r
}

func components(ids []string, graph map[string]Node, accept func(string, Edge) bool) [][]string {
	index, low := map[string]int{}, map[string]int{}
	active := map[string]bool{}
	stack := []string{}
	next := 0
	result := [][]string{}
	var visit func(string)
	visit = func(id string) {
		next++
		index[id], low[id] = next, next
		stack = append(stack, id)
		active[id] = true
		for _, e := range graph[id].Edges {
			if _, ok := graph[e.To]; !ok || !accept(id, e) {
				continue
			}
			if index[e.To] == 0 {
				visit(e.To)
				low[id] = min(low[id], low[e.To])
			} else if active[e.To] {
				low[id] = min(low[id], index[e.To])
			}
		}
		if low[id] != index[id] {
			return
		}
		c := []string{}
		for {
			v := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			active[v] = false
			c = append(c, v)
			if v == id {
				break
			}
		}
		slices.Sort(c)
		result = append(result, c)
	}
	for _, id := range ids {
		if index[id] == 0 {
			visit(id)
		}
	}
	slices.SortFunc(result, func(a, b []string) int { return slices.Compare(a, b) })
	return result
}
