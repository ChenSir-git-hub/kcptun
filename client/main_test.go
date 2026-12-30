package main

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xtaci/smux"
)

func newTestSmuxPair(t *testing.T) (*smux.Session, *smux.Session) {
	t.Helper()
	cConn, sConn := net.Pipe()
	cfg := smux.DefaultConfig()
	cfg.KeepAliveDisabled = true

	clientSess, err := smux.Client(cConn, cfg)
	if err != nil {
		t.Fatalf("smux.Client: %v", err)
	}
	serverSess, err := smux.Server(sConn, cfg)
	if err != nil {
		clientSess.Close()
		t.Fatalf("smux.Server: %v", err)
	}
	t.Cleanup(func() {
		clientSess.Close()
		serverSess.Close()
	})
	return clientSess, serverSess
}

func TestScavengeSessionsReapsIdleAndClearsTailRefs(t *testing.T) {
	idleSess, _ := newTestSmuxPair(t)
	busySess, busyServer := newTestSmuxPair(t)

	// Open one active stream on busySess so it must not be idle-reaped before killAt.
	go func() {
		st, err := busyServer.AcceptStream()
		if err == nil {
			defer st.Close()
			buf := make([]byte, 1)
			_, _ = st.Read(buf)
		}
	}()
	activeStream, err := busySess.OpenStream()
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	defer activeStream.Close()

	now := time.Now()
	list := make([]timedSession, 2, 4)
	list[0] = timedSession{
		session:    idleSess,
		expireAt:   now.Add(-10 * time.Second),
		idleReapAt: now.Add(-5 * time.Second),
		killAt:     now.Add(10 * time.Minute),
	}
	list[1] = timedSession{
		session:    busySess,
		expireAt:   now.Add(-10 * time.Second),
		idleReapAt: now.Add(-5 * time.Second),
		killAt:     now.Add(10 * time.Minute),
	}

	remaining := scavengeSessions(list, now)
	if !idleSess.IsClosed() {
		t.Fatalf("expected expired idle session to be closed immediately")
	}
	if busySess.IsClosed() {
		t.Fatalf("expected busy session with active stream to stay open until killAt")
	}
	if len(remaining) != 1 || remaining[0].session != busySess {
		t.Fatalf("unexpected remaining sessions: len=%d", len(remaining))
	}

	// Verify trailing element in backing array was zeroed to allow GC.
	full := remaining[:cap(remaining)]
	if full[1].session != nil {
		t.Fatalf("expected pruned trailing slice slot to be cleared to nil")
	}

	// Past killAt, even the busy session must be closed.
	remaining = scavengeSessions(remaining, now.Add(11*time.Minute))
	if !busySess.IsClosed() {
		t.Fatalf("expected session past killAt to be closed")
	}
	if len(remaining) != 0 {
		t.Fatalf("expected empty list after TTL expiry, got %d", len(remaining))
	}
	if full[0].session != nil {
		t.Fatalf("expected slot 0 in backing array to be cleared to nil")
	}
}

func TestReplaceSessionClosesImmediatelyOnFatalError(t *testing.T) {
	oldSess, _ := newTestSmuxPair(t)
	newSess, _ := newTestSmuxPair(t)

	var dials atomic.Int32
	chScavenger := make(chan timedSession, 4)
	pool := newSessionPool(&Config{Conn: 1, AutoExpire: 0, ScavengeTTL: 600}, nil, nil, nil, chScavenger)
	pool.slots[0].session = oldSess
	pool.dialFn = func() *smux.Session {
		dials.Add(1)
		return newSess
	}

	var wg sync.WaitGroup
	results := make([]*smux.Session, 2)
	for i := range results {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx] = pool.replaceSession(0, oldSess, errors.New("broken pipe"))
		}(i)
	}
	wg.Wait()

	if dials.Load() != 1 {
		t.Fatalf("expected coalesced single dial, got %d", dials.Load())
	}
	for i, got := range results {
		if got != newSess {
			t.Fatalf("caller %d got unexpected session", i)
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	for !oldSess.IsClosed() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !oldSess.IsClosed() {
		t.Fatalf("expected old session to be closed immediately on fatal OpenStream error")
	}
	if len(chScavenger) != 0 {
		t.Fatalf("did not expect fatally failed session to be queued in scavenger")
	}
}

func TestReplaceSessionDrainsGracefullyOnGoAwayAndTimeout(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "ErrGoAway", err: smux.ErrGoAway},
		{name: "ErrTimeout", err: smux.ErrTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			oldSess, oldServer := newTestSmuxPair(t)
			newSess, _ := newTestSmuxPair(t)

			go func() {
				st, err := oldServer.AcceptStream()
				if err == nil {
					defer st.Close()
					buf := make([]byte, 1)
					_, _ = st.Read(buf)
				}
			}()
			activeStream, err := oldSess.OpenStream()
			if err != nil {
				t.Fatalf("OpenStream: %v", err)
			}
			defer activeStream.Close()

			chScavenger := make(chan timedSession, 4)
			pool := newSessionPool(&Config{Conn: 1, AutoExpire: 0, ScavengeTTL: 0}, nil, nil, nil, chScavenger)
			pool.slots[0].session = oldSess
			pool.dialFn = func() *smux.Session { return newSess }

			got := pool.replaceSession(0, oldSess, tc.err)
			if got != newSess {
				t.Fatalf("expected replacement session")
			}

			var item timedSession
			select {
			case item = <-chScavenger:
			case <-time.After(2 * time.Second):
				t.Fatalf("expected retired session to be queued in scavenger")
			}

			if oldSess.IsClosed() {
				t.Fatalf("expected session with active stream to stay open on %v", tc.err)
			}
			if item.session != oldSess || !item.killAt.IsZero() {
				t.Fatalf("unexpected scavenger item: sessionMatch=%v killAt=%v", item.session == oldSess, item.killAt)
			}

			// With active stream still open and zero killAt, scavenger keeps it alive.
			list := upsertTimedSession(nil, item)
			list = scavengeSessions(list, item.idleReapAt.Add(time.Minute))
			if oldSess.IsClosed() || len(list) != 1 {
				t.Fatalf("expected active session to remain open until idle")
			}

			// Once the active stream closes, scavenger reaps the retired session.
			activeStream.Close()
			list = scavengeSessions(list, item.idleReapAt.Add(time.Minute))
			if !oldSess.IsClosed() || len(list) != 0 {
				t.Fatalf("expected idle retired session to be closed and pruned")
			}
		})
	}
}

func TestUpsertTimedSessionDeduplicatesAndTightensDeadlines(t *testing.T) {
	sess, _ := newTestSmuxPair(t)
	now := time.Now()

	list := upsertTimedSession(nil, timedSession{
		session:    sess,
		expireAt:   now.Add(time.Hour),
		idleReapAt: now.Add(time.Hour + 5*time.Second),
		killAt:     now.Add(time.Hour + 10*time.Minute),
	})
	early := timedSession{
		session:    sess,
		expireAt:   now,
		idleReapAt: now.Add(5 * time.Second),
		killAt:     now.Add(10 * time.Minute),
	}
	list = upsertTimedSession(list, early)
	if len(list) != 1 {
		t.Fatalf("expected deduplicated slice of len 1, got %d", len(list))
	}
	if !list[0].idleReapAt.Equal(early.idleReapAt) || !list[0].killAt.Equal(early.killAt) {
		t.Fatalf("expected deadlines to tighten to earlier retirement values")
	}
}
