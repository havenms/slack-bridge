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
	"errors"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	linktransport "github.com/havenms/bridge-linktransport"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

// fakeSlack is the platform and the bridge database of one login.
type fakeSlack struct {
	mu        sync.Mutex
	pageSize  int
	chats     map[networkid.PortalID][]Message // newest first
	activity  map[networkid.PortalID]time.Time
	db        map[networkid.MessageID]int // how many times the bridge holds it
	history   map[networkid.MessageID]bool
	watermark time.Time
	ready     bool
	pageReads int
	failOn    func(chat networkid.PortalID, cursor string) error
	expired   int
	health    int
	block     chan struct{}
	passes    int
}

func newFakeSlack() *fakeSlack {
	return &fakeSlack{
		pageSize: 20,
		chats:    map[networkid.PortalID][]Message{},
		activity: map[networkid.PortalID]time.Time{},
		db:       map[networkid.MessageID]int{},
		history:  map[networkid.MessageID]bool{},
		ready:    true,
	}
}

// deliver adds a message on Slack; held says whether the bridge got it.
func (f *fakeSlack) deliver(chat networkid.PortalID, id string, at time.Time, held bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	msg := Message{ID: networkid.MessageID(id), Timestamp: at}
	f.chats[chat] = append([]Message{msg}, f.chats[chat]...)
	if at.After(f.activity[chat]) {
		f.activity[chat] = at
	}
	if held {
		f.db[msg.ID]++
	}
}

func (f *fakeSlack) Ready() bool { f.mu.Lock(); defer f.mu.Unlock(); return f.ready }

func (f *fakeSlack) ChangedChats(ctx context.Context, since time.Time) ([]Chat, error) {
	f.mu.Lock()
	f.passes++
	block := f.block
	f.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []Chat
	for id, at := range f.activity {
		if !at.Before(since) {
			out = append(out, Chat{Key: networkid.PortalKey{ID: id}, LastActivity: at})
		}
	}
	// Slack lists conversations newest first.
	sort.Slice(out, func(i, j int) bool {
		if !out[i].LastActivity.Equal(out[j].LastActivity) {
			return out[i].LastActivity.After(out[j].LastActivity)
		}
		return out[i].Key.ID < out[j].Key.ID
	})
	return out, nil
}

func (f *fakeSlack) MessagesBefore(_ context.Context, chat Chat, cursor string) (Page, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pageReads++
	if f.failOn != nil {
		if err := f.failOn(chat.Key.ID, cursor); err != nil {
			return Page{}, err
		}
	}
	all := f.chats[chat.Key.ID]
	from := 0
	if cursor != "" {
		from, _ = strconv.Atoi(cursor)
	}
	to := min(from+f.pageSize, len(all))
	page := Page{Messages: append([]Message(nil), all[from:to]...), HasMore: to < len(all)}
	if page.HasMore {
		page.Next = strconv.Itoa(to)
	}
	return page, nil
}

func (f *fakeSlack) Has(_ context.Context, _ Chat, id networkid.MessageID) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.db[id] > 0, nil
}

func (f *fakeSlack) Queue(_ context.Context, _ Chat, msgs []Message, history func(Message) bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i, msg := range msgs {
		if i > 0 && msg.Timestamp.Before(msgs[i-1].Timestamp) {
			return fmt.Errorf("queued out of order")
		}
		f.db[msg.ID]++
		f.history[msg.ID] = history(msg)
	}
	return nil
}

func (f *fakeSlack) Watermark() time.Time { f.mu.Lock(); defer f.mu.Unlock(); return f.watermark }

func (f *fakeSlack) SaveWatermark(_ context.Context, at time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.watermark = at
	return nil
}

func (f *fakeSlack) SessionExpired(context.Context, error) { f.mu.Lock(); f.expired++; f.mu.Unlock() }
func (f *fakeSlack) HealthChanged(context.Context)         { f.mu.Lock(); f.health++; f.mu.Unlock() }

// clock is a settable time.
type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) get() time.Time      { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *clock) set(t time.Time)     { c.mu.Lock(); c.now = t; c.mu.Unlock() }
func (c *clock) add(d time.Duration) { c.mu.Lock(); c.now = c.now.Add(d); c.mu.Unlock() }

func newIncoming(f *fakeSlack, c *clock) *Incoming {
	in := NewIncoming(f, zerolog.Nop())
	in.now = c.get
	return in
}

func noPace(t *testing.T) {
	old := pace
	pace = 0
	t.Cleanup(func() { pace = old })
}

// TestLongOfflineCatchUp: the computer is away for a long time while
// messages arrive in many chats. On its return, every message since the
// watermark arrives exactly once.
func TestLongOfflineCatchUp(t *testing.T) {
	noPace(t)
	f := newFakeSlack()
	c := &clock{now: time.Date(2026, 1, 5, 9, 0, 0, 0, time.UTC)}
	in := newIncoming(f, c)

	// Before the gap: 60 chats with history that the bridge holds, and one
	// old message that the bridge never got (before the watermark: the
	// backfill owns it, the catch-up must not touch it).
	for chat := 0; chat < 60; chat++ {
		for i := 0; i < 5; i++ {
			f.deliver(chatID(chat), fmt.Sprintf("old-%d-%d", chat, i), c.get().Add(-time.Duration(60-i)*time.Hour), true)
		}
	}
	f.deliver(chatID(0), "never-held", c.get().Add(-30*time.Hour), false)
	if err := in.Run(context.Background(), ReasonReconnect); err != nil {
		t.Fatal(err)
	}
	watermark := f.Watermark()
	if !watermark.Equal(c.get()) {
		t.Fatalf("a new login did not set the watermark: %v", watermark)
	}

	// The gap: about four years. 45 of the 60 chats and 8 new chats get
	// messages, up to 230 in one chat (12 pages). The socket delivered a
	// few of them (and the own sends) before it went down.
	want := map[networkid.MessageID]bool{}
	at := watermark
	for chat := 0; chat < 53; chat++ {
		if chat >= 15 && chat < 45 {
			continue
		}
		n := 3 + chat*4
		for i := 0; i < n; i++ {
			at = at.Add(97 * time.Minute)
			id := fmt.Sprintf("gap-%d-%d", chat, i)
			held := i%11 == 0
			f.deliver(chatID(chat), id, at, held)
			want[networkid.MessageID(id)] = true
		}
	}
	// A message inside the overlap that the bridge holds already.
	f.deliver(chatID(3), "overlap", watermark.Add(-time.Minute), true)
	want["overlap"] = true
	c.set(at.Add(4 * 365 * 24 * time.Hour))
	// A message that is younger than StreamGrace: the socket owns it now.
	f.deliver(chatID(1), "young", c.get().Add(-30*time.Second), false)

	// The first pass fails half way: the computer drops off again.
	failed := false
	f.failOn = func(chat networkid.PortalID, cursor string) error {
		if !failed && chat == chatID(52) && cursor != "" {
			failed = true
			return &linktransport.Error{Code: linktransport.CodeDeviceOffline}
		}
		return nil
	}
	passStart := c.get()
	if err := in.Run(context.Background(), ReasonOnline); !IsNotSentLinkError(err) {
		t.Fatalf("got %v; want the link error", err)
	}
	if !f.Watermark().Equal(watermark) {
		t.Fatal("a failed pass moved the watermark")
	}
	c.add(time.Hour)
	if err := in.Run(context.Background(), ReasonOnline); err != nil {
		t.Fatal(err)
	}
	if !f.Watermark().Equal(passStart) {
		t.Fatalf("watermark %v; want the start of the pass %v", f.Watermark(), passStart)
	}
	if !failed || f.passes != 1 {
		t.Fatalf("failed %v, listed %d times; the second run must go on with the first list", failed, f.passes)
	}

	for id := range want {
		if f.db[id] != 1 {
			t.Errorf("%s: held %d times; want exactly once", id, f.db[id])
		}
		if f.db[id] == 1 && !f.history[id] && id != "overlap" && !hasPrefix(string(id), "gap-") {
			t.Errorf("%s: not marked as history", id)
		}
	}
	for id, n := range f.db {
		if n != 1 {
			t.Errorf("%s: held %d times", id, n)
		}
	}
	if f.db["never-held"] != 0 {
		t.Error("the catch-up read before the watermark")
	}
	if f.db["young"] != 0 {
		t.Error("the catch-up took a message inside StreamGrace")
	}
	for id, history := range f.history {
		if !history {
			t.Errorf("%s: a message from years ago is not history", id)
		}
	}

	// The next pass brings the young message, and nothing twice.
	c.add(time.Hour)
	if err := in.Run(context.Background(), ReasonTimer); err != nil {
		t.Fatal(err)
	}
	if f.db["young"] != 1 {
		t.Fatal("the next pass did not bring the young message")
	}
	for id, n := range f.db {
		if n != 1 {
			t.Errorf("%s: held %d times after the next pass", id, n)
		}
	}
}

func hasPrefix(s, p string) bool { return len(s) >= len(p) && s[:len(p)] == p }

func chatID(n int) networkid.PortalID { return networkid.PortalID(fmt.Sprintf("chat-%02d", n)) }

func TestMissedByStream(t *testing.T) {
	noPace(t)
	f := newFakeSlack()
	c := &clock{now: time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)}
	in := newIncoming(f, c)
	f.watermark = c.get()
	in.StreamUp()
	c.add(10 * time.Minute)
	f.deliver(chatID(0), "lost", c.get(), false)
	c.add(5 * time.Minute)
	if err := in.Run(context.Background(), ReasonTimer); err != nil {
		t.Fatal(err)
	}
	info, ok := in.Info()[IncomingStateKey].(map[string]any)
	if !ok || info["missed_by_stream"] != 1 || f.health != 1 {
		t.Fatalf("info %v, health %d", in.Info(), f.health)
	}
	if f.history["lost"] {
		t.Fatal("a fresh message is history")
	}
}

func TestSessionExpiredKeepsTheWatermark(t *testing.T) {
	noPace(t)
	f := newFakeSlack()
	c := &clock{now: time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)}
	in := newIncoming(f, c)
	f.watermark = c.get()
	c.add(time.Hour)
	f.deliver(chatID(0), "a", c.get(), false)
	c.add(time.Hour)
	f.failOn = func(networkid.PortalID, string) error { return fmt.Errorf("token invalidated: %w", ErrSessionExpired) }
	if err := in.Run(context.Background(), ReasonTimer); !errors.Is(err, ErrSessionExpired) {
		t.Fatal(err)
	}
	if f.expired != 1 || !f.Watermark().Equal(c.get().Add(-2*time.Hour)) || in.resume != nil {
		t.Fatalf("expired %d, watermark %v", f.expired, f.Watermark())
	}
	// The person signs in again; the pass reads everything since then.
	f.failOn = nil
	if err := in.Run(context.Background(), ReasonReconnect); err != nil || f.db["a"] != 1 {
		t.Fatalf("err %v, held %d", err, f.db["a"])
	}
}

func TestNotReady(t *testing.T) {
	f := newFakeSlack()
	f.ready = false
	f.watermark = time.Now()
	in := NewIncoming(f, zerolog.Nop())
	if err := in.Run(context.Background(), ReasonTimer); !errors.Is(err, ErrNotReady) || f.passes != 0 {
		t.Fatalf("got %v", err)
	}
}

// TestOnePassAtATime: triggers during a pass queue exactly one more pass.
func TestOnePassAtATime(t *testing.T) {
	noPace(t)
	f := newFakeSlack()
	f.watermark = time.Now().Add(-time.Hour)
	f.block = make(chan struct{})
	in := NewIncoming(f, zerolog.Nop())
	in.Start(context.Background())
	defer in.Stop()

	in.Trigger(ReasonOnline)
	waitFor(t, func() bool { f.mu.Lock(); defer f.mu.Unlock(); return f.passes == 1 })
	for i := 0; i < 5; i++ {
		in.Trigger(ReasonReconnect)
		in.Trigger(ReasonOnline)
	}
	f.mu.Lock()
	block := f.block
	f.block = nil
	f.mu.Unlock()
	close(block)
	waitFor(t, func() bool { f.mu.Lock(); defer f.mu.Unlock(); return f.passes == 2 })
	time.Sleep(50 * time.Millisecond)
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.passes != 2 {
		t.Fatalf("%d passes; want 2", f.passes)
	}
}

func TestStopEndsTheLoop(t *testing.T) {
	f := newFakeSlack()
	in := NewIncoming(f, zerolog.Nop())
	in.Start(context.Background())
	in.Start(context.Background())
	in.Stop()
	in.Trigger(ReasonTimer)
	in.Stop()
}

func waitFor(t *testing.T, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestLinkWatchWakesAndTriggers(t *testing.T) {
	l := NewLink("", "")
	edges := make(chan linktransport.Presence)
	l.edges = func(context.Context) <-chan linktransport.Presence { return edges }
	var mu sync.Mutex
	calls := 0
	l.Watch(context.Background(), func() { mu.Lock(); calls++; mu.Unlock() })
	l.Watch(context.Background(), func() { mu.Lock(); calls += 10; mu.Unlock() })
	defer l.Stop()
	woken1, woken2 := l.Woken(), l.Woken()
	edges <- linktransport.Presence{Online: true}
	select {
	case <-l.Wake():
	case <-time.After(5 * time.Second):
		t.Fatal("no wake")
	}
	for _, woken := range []<-chan struct{}{woken1, woken2} {
		select {
		case <-woken:
		case <-time.After(5 * time.Second):
			t.Fatal("a waiter missed the edge")
		}
	}
	select {
	case <-l.Woken():
		t.Fatal("a new waiter saw an old edge")
	default:
	}
	waitFor(t, func() bool { mu.Lock(); defer mu.Unlock(); return calls == 10 })
	if RetryWait(3) != 8*time.Second || RetryWait(40) != 256*time.Second {
		t.Fatal("retry wait")
	}
}
