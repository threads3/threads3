// Package store is an in-memory user store.
package store

import "sync"

// User is a stored user.
type User struct {
	ID     int
	Name   string
	Tags   []string
	Active bool
}

// Store holds users in insertion order.
type Store struct {
	mu    sync.RWMutex
	users []User
}

// New returns an empty store.
func New() *Store { return &Store{} }

// Add appends a user.
func (s *Store) Add(u User) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.users = append(s.users, u)
}

// All returns every user in insertion order.
func (s *Store) All() []User {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.users
}

// Get returns the user with id.
func (s *Store) Get(id int) (User, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, u := range s.users {
		if u.ID == id {
			return u, true
		}
	}
	return User{}, false
}
