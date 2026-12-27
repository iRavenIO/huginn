// Package places bounds how many tries run at once in one copy of the service. A place is taken only when the
// body of the request is there, so that a slow one keeps nobody out.
package places

import "sync"

const (
	AtOnce = 4 // of one copy
	OfOne  = 2 // of one member, so that a place is left for another
)

// Places are the tries at work. The zero value is ready.
type Places struct {
	mu  sync.Mutex
	all int
	of  map[string]int
}

// Take gives a member a place, if there is one.
func (p *Places) Take(member string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.all >= AtOnce || p.of[member] >= OfOne {
		return false
	}
	if p.of == nil {
		p.of = map[string]int{}
	}
	p.all++
	p.of[member]++
	return true
}

// Give takes a place back.
func (p *Places) Give(member string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.all--
	if p.of[member]--; p.of[member] == 0 {
		delete(p.of, member)
	}
}

// Taken is how many places are taken.
func (p *Places) Taken() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.all
}
