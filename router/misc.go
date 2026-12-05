/*
   Copyright 2024 Josh Deprez

   Licensed under the Apache License, Version 2.0 (the "License");
   you may not use this file except in compliance with the License.
   You may obtain a copy of the License at

       http://www.apache.org/licenses/LICENSE-2.0

   Unless required by applicable law or agreed to in writing, software
   distributed under the License is distributed on an "AS IS" BASIS,
   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
   See the License for the specific language governing permissions and
   limitations under the License.
*/

package router

import (
	"maps"
	"slices"
	"sync"
)

// Set is a generic set.
// Yep, yet another set implementation. Took me 2 minutes to write *shrug*
type Set[K comparable] map[K]struct{}

func MakeSet[K comparable](ss ...K) Set[K] {
	set := make(Set[K], len(ss))
	set.Insert(ss...)
	return set
}

func (s Set[K]) ToSlice() []K {
	return slices.Collect(maps.Keys(s))
}

func (s Set[K]) Contains(k K) bool {
	_, c := s[k]
	return c
}

func (s Set[K]) Insert(ks ...K) {
	for _, k := range ks {
		s[k] = struct{}{}
	}
}

func (s Set[K]) Add(t Set[K]) {
	maps.Copy(s, t)
}

func (s Set[K]) Len() int {
	return len(s)
}

// SSet is a Set plus a mutex for concurrent-safe operations.
type SSet[K comparable] struct {
	mu sync.RWMutex
	s  Set[K]
}

func MakeSSet[K comparable](ss ...K) *SSet[K] {
	return &SSet[K]{s: MakeSet(ss...)}
}

func (s *SSet[K]) ToSlice() []K {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.s.ToSlice()
}

func (s *SSet[K]) ToSet() Set[K] {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return maps.Clone(s.s)
}

func (s *SSet[K]) All(yield func(K) bool) {
	if s == nil {
		return
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	for k := range s.s {
		if !yield(k) {
			return
		}
	}
}

func (s *SSet[K]) Contains(k K) bool {
	if s == nil {
		return false
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.s.Contains(k)
}

// Len returns the number of items in the set. If s is nil, it returns 0.
func (s *SSet[K]) Len() int {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.s)
}

func (s *SSet[K]) Insert(ks ...K) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.s.Insert(ks...)
}

func (s *SSet[K]) Replace(ks ...K) Set[K] {
	ns := MakeSet(ks...)
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.s
	s.s = ns
	return old
}

func (s *SSet[K]) Delete(ks ...K) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, k := range ks {
		delete(s.s, k)
	}
}

func (s *SSet[K]) Add(t Set[K]) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.s.Add(t)
}

// nilToZero returns the zero value for T if a is nil, otherwise it type-asserts
// a as T.
func nilToZero[T any](a any) T {
	if a == nil {
		var zero T
		return zero
	}
	return a.(T)
}

// bool2Int maps false to 0 and true to 1.
func bool2Int(b bool) int {
	if b {
		return 1
	}
	return 0
}

// withLock runs f under the lock l.
func withLock(l sync.Locker, f func()) {
	l.Lock()
	defer l.Unlock()
	f()
}

// withRLock runs f under the rlock l.
func withRLock(l *sync.RWMutex, f func()) {
	l.RLock()
	defer l.RUnlock()
	f()
}
