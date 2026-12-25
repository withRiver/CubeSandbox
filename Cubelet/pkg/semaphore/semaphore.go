// Copyright (c) 2024 Tencent Inc.
// SPDX-License-Identifier: Apache-2.0
//

// Copyright 2017 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Package semaphore provides a weighted semaphore implementation.
// ref: https://github.com/golang/go/issues/29721
package semaphore

import (
	"container/list"
	"context"
	"sync"
)

type waiter struct {
	n     int64
	ready chan<- struct{}
	list  *list.List
	elem  *list.Element
}

func NewWeighted(n int64) *Weighted {
	w := &Weighted{size: n}
	return w
}

type Weighted struct {
	size              int64
	cur               int64
	mu                sync.Mutex
	waiters           list.List
	impossibleWaiters list.List
}

func (s *Weighted) GetCurrent() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cur
}

func (s *Weighted) Acquire(ctx context.Context, n int64) error {
	s.mu.Lock()
	if s.size-s.cur >= n && s.waiters.Len() == 0 {
		s.cur += n
		s.mu.Unlock()
		return nil
	}

	var waiterList = &s.waiters

	if n > s.size {

		waiterList = &s.impossibleWaiters
	}

	ready := make(chan struct{})
	w := &waiter{n: n, ready: ready, list: waiterList}
	w.elem = waiterList.PushBack(w)
	s.mu.Unlock()

	select {
	case <-ctx.Done():
		err := ctx.Err()
		s.mu.Lock()
		select {
		case <-ready:
			// The grant won the race with cancellation. The caller must release it.
			err = nil
		default:
			isFront := w.list == &s.waiters && w.elem == s.waiters.Front()
			if w.list != nil && w.elem != nil {
				w.list.Remove(w.elem)
				w.list = nil
				w.elem = nil
			}
			// If we were at the front, notify subsequent waiters that may now fit.
			if isFront {
				s.notifyWaiters()
			}
		}
		s.mu.Unlock()
		return err

	case <-ready:
		return nil
	}
}

func (s *Weighted) TryAcquire(n int64) (int64, bool) {
	s.mu.Lock()
	success := s.size-s.cur >= n && s.waiters.Len() == 0
	if success {
		s.cur += n
	}
	cur := s.cur
	s.mu.Unlock()
	return cur, success
}

func (s *Weighted) Release(n int64) {
	s.mu.Lock()
	s.cur -= n
	if s.cur < 0 {
		s.mu.Unlock()
		panic("semaphore: bad release")
	}
	s.notifyWaiters()
	s.mu.Unlock()
}

// notifyWaiters grants available capacity to waiters in FIFO order.
// The caller must hold s.mu.
func (s *Weighted) notifyWaiters() {
	for {
		next := s.waiters.Front()
		if next == nil {
			break // No more waiters blocked.
		}

		w := next.Value.(*waiter)
		if s.size-s.cur < w.n {
			// Not enough tokens for the next waiter. Leave all remaining waiters
			// blocked to avoid starving large requests.
			break
		}

		s.cur += w.n
		s.waiters.Remove(next)
		w.list = nil
		w.elem = nil
		close(w.ready)
	}
}

func (s *Weighted) Size() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.size
}

func (s *Weighted) Resize(n int64) {
	s.mu.Lock()
	s.size = n
	if s.size < 0 {
		s.mu.Unlock()
		panic("semaphore: bad resize")
	}

	for element := s.impossibleWaiters.Front(); element != nil; {
		next := element.Next()
		w := element.Value.(*waiter)
		if s.size >= w.n {
			s.impossibleWaiters.Remove(element)
			w.list = &s.waiters
			w.elem = s.waiters.PushBack(w)
		}
		element = next
	}

	for element := s.waiters.Front(); element != nil; {
		next := element.Next()
		w := element.Value.(*waiter)
		if s.size < w.n {
			s.waiters.Remove(element)
			w.list = &s.impossibleWaiters
			w.elem = s.impossibleWaiters.PushBack(w)
		}
		element = next
	}

	s.notifyWaiters()
	s.mu.Unlock()
}
