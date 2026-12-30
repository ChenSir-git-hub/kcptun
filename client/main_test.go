package main

import (
	"net"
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
