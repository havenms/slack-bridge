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

// The catch-up: incoming messages must not depend on one live socket.
//
// Slack delivers a message to the bridge on the realtime socket. A socket
// that is down, or open but silent, loses messages. And a sign-in on CommSync
// Link has no socket at all while the person's computer is asleep or off.
// The catch-up finds every message that the bridge does not hold, however
// long the computer was away.
//
// The contract:
//
//  1. Each login keeps a watermark in the bridge database (the login
//     metadata): the start time of the last pass that read every changed
//     chat in full.
//  2. A pass runs on each online edge of the link (Transport.OnlineEdges),
//     on every reconnect of the Slack socket, and on one slow safety timer.
//  3. A pass lists every chat with activity since the watermark, and pages
//     each one back to the watermark. It also reads every thread with a
//     reply since the watermark, however old the first message of the
//     thread is. It queues every message that the database does not hold,
//     oldest first. There is no count or age cap.
//  4. The watermark moves to the start time of the pass only after the whole
//     pass succeeded. A pass that fails keeps its list, and the next trigger
//     goes on with the chats that it did not finish.
//  5. One pass runs at a time for each login. A trigger during a pass queues
//     one more pass.
//  6. An error of one chat (ErrChat: Slack refused that conversation, or it
//     has no room yet) never stops the other chats. The pass reads every
//     other chat, keeps the failed chat for the next run, and runs again
//     after RetrySoon. A chat that fails in ChatFailureLimit runs in a row
//     is left out with a warning and a health counter, so the watermark can
//     move. A pass that has not finished after ResumeMaxAge lists the chats
//     again from the same watermark.
//
// Only two limits are honest: Slack no longer holds a message, or the
// session expired. An expired session reports bad credentials (the person
// sees "sign in again"). A new sign-in of the same account keeps the
// watermark (connector.UserLoginMetadata.CommSyncSyncedUntilMS), so the
// first pass after it reads everything since the old session last synced
// in full.
//
// A brand-new login has no watermark. Its first pass only sets the
// watermark: the initial sync of upstream owns the history from before the
// sign-in.

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

const (
	// SafetyTimer is the time between two passes that no other trigger
	// started.
	SafetyTimer = 30 * time.Minute
	// Overlap is how far before the watermark a pass reads. It covers a
	// clock that differs between Slack and the bridge. The database check
	// makes the overlap free of duplicates.
	Overlap = 10 * time.Minute
	// StreamGrace is the time the socket has to deliver a message. A pass
	// leaves a younger message to the socket and to the next pass, because
	// the bridge can still be writing the row of an own send.
	StreamGrace = 2 * time.Minute
	// HistoryAge is the age above which a message that a pass brings is
	// history: CommSync files it with no badge, no push, and no AI run.
	HistoryAge = 6 * time.Hour

	// HistoryContentKey marks a message that CommSync files as history.
	HistoryContentKey = "com.commsync.history"
	// IncomingStateKey is the key of the incoming health in the bridge state.
	IncomingStateKey = "com.commsync.incoming"

	// ChatFailureLimit is how many runs in a row one chat may fail with an
	// error of its own (ErrChat) before a pass leaves it out.
	ChatFailureLimit = 3
	// RetrySoon is the wait before the next run when a run kept chats that
	// failed with an error of their own.
	RetrySoon = time.Minute
	// ResumeMaxAge is the age at which a pass that has not finished lists
	// the chats again. The watermark did not move, so the new list starts
	// at the same point and misses nothing.
	ResumeMaxAge = time.Hour

	ReasonOnline    = "online"
	ReasonReconnect = "reconnect"
	ReasonTimer     = "timer"
)

// pace is the wait between two page reads of one chat.
var pace = time.Second

// ErrSessionExpired marks a source error that means Slack ended the session.
var ErrSessionExpired = errors.New("the Slack session expired")

// ErrNotReady is the error of a pass that found no live session to read with.
var ErrNotReady = errors.New("the login has no live connection to Slack")

// ErrChat marks an error of one chat: Slack answered for that conversation
// only (it was deleted, or the person left it), or the chat has no room.
// Any other error is an error of the whole login (the link, a rate limit,
// the network), and the pass stops at it.
var ErrChat = errors.New("an error of one chat")

// ErrNoRoom is the error of a changed chat that has no room. The catch-up
// cannot queue its messages yet.
var ErrNoRoom = fmt.Errorf("%w: the chat has no room", ErrChat)

// Chat is one chat that changed since the watermark.
type Chat struct {
	Key          networkid.PortalKey
	LastActivity time.Time
	// Threads are the first messages of the threads of the chat with a reply
	// at or after the start of the pass window, of any age. A page that
	// reaches the start of the window never holds an older first message,
	// so the catch-up reads these threads on their own.
	Threads []networkid.MessageID
	// Data is what the source needs to page the chat.
	Data any
}

// Message is one message of a page, before conversion.
type Message struct {
	ID        networkid.MessageID
	Timestamp time.Time
	Data      any
}

// Page is one page of a chat, from the newest message back.
type Page struct {
	Messages []Message
	// Next is the cursor of the next older page.
	Next    string
	HasMore bool
	// Threads are the first messages whose thread replies the page holds
	// already. The catch-up does not read those threads again.
	Threads []networkid.MessageID
}

// Source is the platform side of the catch-up.
type Source interface {
	// Ready is true when the login has a live session to read with.
	Ready() bool
	// ChangedChats lists every chat with activity at or after since. It
	// also makes sure that each chat has a room.
	ChangedChats(ctx context.Context, since time.Time) ([]Chat, error)
	// MessagesBefore reads one page of a chat. An empty cursor is the
	// newest page.
	MessagesBefore(ctx context.Context, chat Chat, cursor string) (Page, error)
	// ThreadMessages reads every reply of one thread at or after since, all
	// pages, with no count cap.
	ThreadMessages(ctx context.Context, chat Chat, root networkid.MessageID, since time.Time) ([]Message, error)
	// Has is true when the database holds the message.
	Has(ctx context.Context, chat Chat, id networkid.MessageID) (bool, error)
	// Queue converts and queues the missing messages of a chat, oldest
	// first. history marks the ones that CommSync files as history.
	Queue(ctx context.Context, chat Chat, msgs []Message, history func(Message) bool) error
	// Watermark is the stored watermark, or zero for a new login.
	Watermark() time.Time
	// SaveWatermark stores the watermark.
	SaveWatermark(ctx context.Context, at time.Time) error
	// SessionExpired reports bad credentials.
	SessionExpired(ctx context.Context, err error)
	// HealthChanged sends the bridge state again, with Incoming.Info.
	HealthChanged(ctx context.Context)
}

// pass is a pass that has not finished.
type pass struct {
	start time.Time
	since time.Time
	chats []Chat
}

// Incoming runs the catch-up of one login.
type Incoming struct {
	src Source
	log zerolog.Logger
	now func() time.Time

	mu      sync.Mutex
	stopped bool
	cancel  context.CancelFunc
	done    chan struct{}
	kick    chan string

	// resume is the pass that the last run did not finish. Only the loop
	// goroutine reads and writes it.
	resume *pass
	// failures counts the runs in a row in which each chat failed with an
	// error of its own. Only the loop goroutine reads and writes it.
	failures map[networkid.PortalKey]int

	health incomingHealth
}

// NewIncoming makes the catch-up of one login. It does nothing before Start.
func NewIncoming(src Source, log zerolog.Logger) *Incoming {
	return &Incoming{src: src, log: log.With().Str("component", "commsync_catch_up").Logger(), now: time.Now}
}

// Start starts the loop and its safety timer. A loop that runs already
// stays as it is. The first pass runs on the first trigger. The online edges
// of the link come through Link.Watch.
func (in *Incoming) Start(ctx context.Context) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.cancel != nil {
		return
	}
	in.stopped = false
	ctx, cancel := context.WithCancel(ctx)
	kick := make(chan string, 1)
	done := make(chan struct{})
	in.cancel, in.kick, in.done = cancel, kick, done
	go in.loop(ctx, kick, done)
}

// Stop sets the stop flag first, then ends the loop and waits for it.
func (in *Incoming) Stop() {
	in.mu.Lock()
	in.stopped = true
	cancel, done := in.cancel, in.done
	in.cancel, in.kick, in.done = nil, nil, nil
	in.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
	in.health.streamDown()
}

// Trigger asks for a pass. During a pass, it queues one more.
func (in *Incoming) Trigger(reason string) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.stopped || in.kick == nil {
		return
	}
	select {
	case in.kick <- reason:
	default:
	}
}

// StreamUp records that the Slack socket is connected, and triggers a pass.
func (in *Incoming) StreamUp() {
	in.health.streamUp(in.now())
	in.Trigger(ReasonReconnect)
}

// StreamDown records that the Slack socket is down.
func (in *Incoming) StreamDown() {
	in.health.streamDown()
}

// Info is the incoming health for the bridge state, or nil when the socket
// missed nothing.
func (in *Incoming) Info() map[string]any {
	return in.health.info()
}

func (in *Incoming) loop(ctx context.Context, kick chan string, done chan struct{}) {
	defer close(done)
	timer := time.NewTimer(SafetyTimer)
	defer timer.Stop()
	for {
		var reason string
		select {
		case <-ctx.Done():
			return
		case reason = <-kick:
		case <-timer.C:
			reason = ReasonTimer
		}
		err := in.Run(ctx, reason)
		if ctx.Err() != nil {
			return
		}
		if err != nil && !errors.Is(err, ErrNotReady) {
			in.log.Warn().Err(err).Str("reason", reason).Msg("The catch-up did not finish; the next trigger goes on with it")
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		if errors.Is(err, ErrChat) {
			// Chats with an error of their own wait: try them again soon.
			timer.Reset(RetrySoon)
		} else {
			timer.Reset(SafetyTimer)
		}
	}
}

// Run runs one pass, or goes on with the pass that the last run did not
// finish. Only the loop calls it; tests call it directly.
func (in *Incoming) Run(ctx context.Context, reason string) error {
	if !in.src.Ready() {
		return ErrNotReady
	}
	log := in.log.With().Str("reason", reason).Logger()
	ctx = log.WithContext(ctx)
	p := in.resume
	if p != nil && in.now().Sub(p.start) > ResumeMaxAge {
		// The list is old: chats that changed since then are not on it.
		// The watermark did not move, so a new list misses nothing.
		log.Debug().Time("pass_start", p.start).Msg("The unfinished catch-up pass is old; listing the chats again")
		in.resume = nil
		p = nil
	}
	if p == nil {
		start := in.now()
		watermark := in.src.Watermark()
		if watermark.IsZero() {
			// A new login: the initial sync owns the history.
			return in.src.SaveWatermark(ctx, start)
		}
		since := watermark.Add(-Overlap)
		chats, err := in.src.ChangedChats(ctx, since)
		if err != nil {
			return in.fail(ctx, err)
		}
		p = &pass{start: start, since: since, chats: chats}
		in.resume = p
		log.Debug().Time("since", since).Int("chats", len(chats)).Msg("Catch-up pass started")
	}
	if in.failures == nil {
		in.failures = map[networkid.PortalKey]int{}
	}
	queued, missed, skipped := 0, 0, 0
	// kept are the chats that failed with an error of their own in this run.
	var kept []Chat
	var chatErr error
	for i, chat := range p.chats {
		q, m, err := in.catchUpChat(ctx, p, chat)
		queued += q
		missed += m
		if err == nil {
			delete(in.failures, chat.Key)
			continue
		}
		if !errors.Is(err, ErrChat) {
			// An error of the whole login: the next run goes on with this
			// chat, the chats after it, and the chats kept before it.
			p.chats = append(kept, p.chats[i:]...)
			in.addMissed(ctx, missed)
			in.addSkipped(ctx, skipped)
			return in.fail(ctx, err)
		}
		in.failures[chat.Key]++
		if in.failures[chat.Key] >= ChatFailureLimit {
			log.Warn().Err(err).Str("portal_id", string(chat.Key.ID)).Int("failures", in.failures[chat.Key]).
				Msg("A chat failed in every recent catch-up run; this pass leaves it out")
			delete(in.failures, chat.Key)
			skipped++
			continue
		}
		log.Debug().Err(err).Str("portal_id", string(chat.Key.ID)).Msg("A chat failed; the next run tries it again")
		kept = append(kept, chat)
		chatErr = err
	}
	in.addMissed(ctx, missed)
	in.addSkipped(ctx, skipped)
	if len(kept) > 0 {
		// The watermark waits for the kept chats.
		p.chats = kept
		return fmt.Errorf("%d chats kept for the next run: %w", len(kept), chatErr)
	}
	p.chats = nil
	if err := in.src.SaveWatermark(ctx, p.start); err != nil {
		return err
	}
	in.resume = nil
	if queued > 0 {
		log.Info().Int("queued", queued).Int("missed_by_stream", missed).Time("watermark", p.start).Msg("Catch-up pass brought messages that the bridge did not have")
	}
	return nil
}

func (in *Incoming) fail(ctx context.Context, err error) error {
	if errors.Is(err, ErrSessionExpired) {
		// The next sign-in keeps the watermark; the pass starts again then.
		in.resume = nil
		in.src.SessionExpired(ctx, err)
	}
	return err
}

// addSkipped records chats that a pass left out after ChatFailureLimit runs.
func (in *Incoming) addSkipped(ctx context.Context, n int) {
	if n == 0 {
		return
	}
	in.health.addSkipped(n, in.now())
	in.src.HealthChanged(ctx)
}

func (in *Incoming) addMissed(ctx context.Context, n int) {
	if n == 0 {
		return
	}
	in.health.addMissed(n, in.now())
	in.log.Warn().Int("missed_by_stream", n).Msg("The Slack socket missed messages; the catch-up brought them")
	in.src.HealthChanged(ctx)
}

// catchUpChat pages one chat back to the start of the pass window, reads
// each thread of the chat with a reply in the window, and queues every
// message that the database does not hold.
func (in *Incoming) catchUpChat(ctx context.Context, p *pass, chat Chat) (queued, missed int, err error) {
	newest := in.now().Add(-StreamGrace)
	var missing []Message
	seen := map[networkid.MessageID]bool{}
	// take keeps the messages of the window that the database lacks. It
	// returns true when a message is older than the window.
	take := func(msgs []Message) (reached bool, err error) {
		for _, msg := range msgs {
			if msg.Timestamp.Before(p.since) {
				reached = true
				continue
			}
			if msg.ID == "" || seen[msg.ID] || msg.Timestamp.After(newest) {
				continue
			}
			seen[msg.ID] = true
			has, err := in.src.Has(ctx, chat, msg.ID)
			if err != nil {
				return reached, err
			}
			if !has {
				missing = append(missing, msg)
			}
		}
		return reached, nil
	}
	wait := func() error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pace):
			return nil
		}
	}
	covered := map[networkid.MessageID]bool{}
	cursor := ""
	for first := true; ; first = false {
		if !first {
			if err := wait(); err != nil {
				return 0, 0, err
			}
		}
		page, err := in.src.MessagesBefore(ctx, chat, cursor)
		if err != nil {
			return 0, 0, err
		}
		for _, root := range page.Threads {
			covered[root] = true
		}
		reached, err := take(page.Messages)
		if err != nil {
			return 0, 0, err
		}
		if reached || !page.HasMore || page.Next == "" || page.Next == cursor {
			break
		}
		cursor = page.Next
	}
	// The threads whose first message is older than every page read.
	for _, root := range chat.Threads {
		if covered[root] {
			continue
		}
		covered[root] = true
		if err := wait(); err != nil {
			return 0, 0, err
		}
		replies, err := in.src.ThreadMessages(ctx, chat, root, p.since)
		if err != nil {
			return 0, 0, err
		}
		if _, err := take(replies); err != nil {
			return 0, 0, err
		}
	}
	if len(missing) == 0 {
		return 0, 0, nil
	}
	sort.SliceStable(missing, func(i, j int) bool { return missing[i].Timestamp.Before(missing[j].Timestamp) })
	now := in.now()
	if err = in.src.Queue(ctx, chat, missing, func(msg Message) bool { return now.Sub(msg.Timestamp) > HistoryAge }); err != nil {
		return 0, 0, err
	}
	for _, msg := range missing {
		if in.health.missedByStreamAt(msg.Timestamp, now) {
			missed++
		}
	}
	return len(missing), missed, nil
}

// MarkHistory adds the history marker to every part of a message.
func MarkHistory(cm *bridgev2.ConvertedMessage) {
	if cm == nil {
		return
	}
	for _, part := range cm.Parts {
		if part.Extra == nil {
			part.Extra = map[string]any{}
		}
		part.Extra[HistoryContentKey] = true
	}
}

// incomingHealth is what the catch-up knows about the socket.
type incomingHealth struct {
	mu             sync.Mutex
	streamUpSince  time.Time
	missedByStream int
	lastMissedAt   time.Time
	skippedChats   int
	lastSkippedAt  time.Time
}

func (h *incomingHealth) streamUp(now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.streamUpSince.IsZero() {
		h.streamUpSince = now
	}
}

func (h *incomingHealth) streamDown() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.streamUpSince = time.Time{}
}

// missedByStreamAt is true for a message that the socket had to deliver:
// the socket was up when Slack took the message, and StreamGrace has passed.
func (h *incomingHealth) missedByStreamAt(at, now time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return !h.streamUpSince.IsZero() && !at.Before(h.streamUpSince) && now.Sub(at) >= StreamGrace
}

func (h *incomingHealth) addMissed(n int, now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.missedByStream += n
	h.lastMissedAt = now
}

func (h *incomingHealth) addSkipped(n int, now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.skippedChats += n
	h.lastSkippedAt = now
}

func (h *incomingHealth) info() map[string]any {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.missedByStream == 0 && h.skippedChats == 0 {
		return nil
	}
	info := map[string]any{}
	if h.missedByStream > 0 {
		info["missed_by_stream"] = h.missedByStream
		info["last_missed_at"] = h.lastMissedAt.UnixMilli()
	}
	if h.skippedChats > 0 {
		// Chats that a pass left out after ChatFailureLimit runs.
		info["skipped_chats"] = h.skippedChats
		info["last_skipped_at"] = h.lastSkippedAt.UnixMilli()
	}
	return map[string]any{IncomingStateKey: info}
}
