// Package service exposes user queries.
package service

import "evaltask/internal/store"

// Service wraps a store.
type Service struct{ st *store.Store }

// New returns a Service.
func New(st *store.Store) *Service { return &Service{st: st} }

// Users returns all users in insertion order.
func (s *Service) Users() []store.User { return s.st.All() }

// Active returns active users in insertion order.
func (s *Service) Active() []store.User {
	var out []store.User
	for _, u := range s.st.All() {
		if u.Active {
			out = append(out, u)
		}
	}
	return out
}
