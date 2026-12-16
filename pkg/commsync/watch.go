// mautrix-slack - A Matrix-Slack puppeting bridge.
// Copyright (C) 2026 CommSync
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package commsync

import (
	"context"
	"sync"
	"time"

	linktransport "github.com/havenms/bridge-linktransport"
)

// LinkRetryAttempts caps the attempt count of a connect retry after a link
// error, so the wait stays at 2^LinkRetryAttempts seconds at most (about
// four minutes). Upstream gives up after a number of attempts; a computer
// that is away for a long time must still come back.
const LinkRetryAttempts = 8

// Link is the link of one sign-in: its transport, and the watch of its
// online edges.
type Link struct {
	Transport *linktransport.Transport

	// edges is Transport.OnlineEdges; tests replace it.
	edges func(ctx context.Context) <-chan linktransport.Presence

	mu       sync.Mutex
	cancel   context.CancelFunc
	wake     chan struct{}
	woken    chan struct{}
	onOnline func()
}

// NewLink makes the link of one sign-in. An empty gateway URL or
// credential gives a link that refuses every request.
func NewLink(gatewayURL, linkLogin string) *Link {
	t := LinkTransport(gatewayURL, linkLogin)
	return &Link{Transport: t, edges: t.OnlineEdges, wake: make(chan struct{}, 1)}
}

// Watch starts the watch of the online edges. Each edge wakes a connect
// retry that waits (Wake), and calls onOnline. A second Watch only changes
// onOnline.
func (l *Link) Watch(ctx context.Context, onOnline func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.onOnline = onOnline
	if l.cancel != nil {
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	l.cancel = cancel
	edges := l.edges(ctx)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case _, ok := <-edges:
				if !ok {
					return
				}
				select {
				case l.wake <- struct{}{}:
				default:
				}
				l.mu.Lock()
				fn := l.onOnline
				if l.woken != nil {
					close(l.woken)
					l.woken = nil
				}
				l.mu.Unlock()
				if fn != nil {
					fn()
				}
			}
		}
	}()
}

// Stop ends the watch.
func (l *Link) Stop() {
	l.mu.Lock()
	cancel := l.cancel
	l.cancel = nil
	l.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// Wake gives a value after an online edge. A connect retry waits on it next
// to its timer.
func (l *Link) Wake() <-chan struct{} {
	if l == nil {
		return nil
	}
	return l.wake
}

// RetryWait is the wait before connect attempt n after a link error.
func RetryWait(attempt int) time.Duration {
	return time.Duration(1<<min(attempt, LinkRetryAttempts)) * time.Second
}

// Woken is a channel that closes at the next online edge. Every waiter
// sees the edge, unlike Wake, which wakes one.
func (l *Link) Woken() <-chan struct{} {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.woken == nil {
		l.woken = make(chan struct{})
	}
	return l.woken
}
