package std

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"testing"

	"github.com/xtaci/qpp"
)

func TestQPPPortRoundTrip(t *testing.T) {
	pad := qpp.NewQPP([]byte("pad-seed"), 16)
	seed := []byte("session-seed")

	aliceConn, bobConn := net.Pipe()
	alice := NewQPPPort(aliceConn, pad, seed)
	bob := NewQPPPort(bobConn, pad, seed)
	t.Cleanup(func() {
		alice.Close()
		bob.Close()
	})

	t.Run("alice to bob", func(t *testing.T) {
		assertRoundTrip(t, alice, bob, []byte("encrypted hello"))
	})

	t.Run("bob to alice", func(t *testing.T) {
		assertRoundTrip(t, bob, alice, []byte("reply payload"))
	})
}

func assertRoundTrip(t *testing.T, writer io.Writer, reader io.Reader, payload []byte) {
	t.Helper()

	recvErr := make(chan error, 1)
	go func() {
		buf := make([]byte, len(payload))
		if _, err := io.ReadFull(reader, buf); err != nil {
			recvErr <- fmt.Errorf("read encrypted payload: %w", err)
			return
		}
		if !bytes.Equal(buf, payload) {
			recvErr <- fmt.Errorf("payload mismatch: got %q want %q", buf, payload)
			return
		}
		recvErr <- nil
	}()

	msg := append([]byte(nil), payload...)
	if n, err := writer.Write(msg); err != nil {
		t.Fatalf("write failed: %v", err)
	} else if n != len(payload) {
		t.Fatalf("write returned %d, want %d", n, len(payload))
	}

	if err := <-recvErr; err != nil {
		t.Fatalf("round trip error: %v", err)
	}
}

type closeWriteRecorder struct {
	io.ReadWriteCloser
	closeWriteCalled bool
}

func (c *closeWriteRecorder) CloseWrite() error {
	c.closeWriteCalled = true
	return nil
}

func TestQPPPortDoesNotMutateInputAndSupportsCloseWrite(t *testing.T) {
	pad := qpp.NewQPP([]byte("pad-seed"), 16)
	seed := []byte("session-seed")

	aliceConn, bobConn := net.Pipe()
	rec := &closeWriteRecorder{ReadWriteCloser: aliceConn}
	alice := NewQPPPort(rec, pad, seed)
	bob := NewQPPPort(bobConn, pad, seed)
	defer alice.Close()
	defer bob.Close()

	orig := []byte("immutable-caller-buffer")
	input := append([]byte(nil), orig...)

	done := make(chan error, 1)
	go func() {
		buf := make([]byte, len(orig))
		_, err := io.ReadFull(bob, buf)
		if err == nil && !bytes.Equal(buf, orig) {
			err = fmt.Errorf("got %q want %q", buf, orig)
		}
		done <- err
	}()

	if _, err := alice.Write(input); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if !bytes.Equal(input, orig) {
		t.Fatalf("Write mutated caller slice: got %q want %q", input, orig)
	}
	if err := <-done; err != nil {
		t.Fatalf("Read: %v", err)
	}

	if err := alice.CloseWrite(); err != nil {
		t.Fatalf("CloseWrite: %v", err)
	}
	if !rec.closeWriteCalled {
		t.Fatalf("CloseWrite was not forwarded to underlying closeWriter")
	}
}

func TestValidateQPPParams(t *testing.T) {
	if _, err := ValidateQPPParams(0, "secret"); err == nil {
		t.Fatalf("expected error for QPPCount=0")
	}
	warnings, err := ValidateQPPParams(16, "short")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(warnings) == 0 {
		t.Fatalf("expected warnings for non-prime count and short key")
	}
}
