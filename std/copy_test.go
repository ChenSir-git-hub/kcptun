package std

import (
	"bytes"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

type writerToStub struct {
	data          []byte
	writeToCalled bool
	readCalled    bool
}

func (w *writerToStub) Read(p []byte) (int, error) {
	w.readCalled = true
	return copy(p, w.data), io.EOF
}

func (w *writerToStub) WriteTo(dst io.Writer) (int64, error) {
	w.writeToCalled = true
	n, err := dst.Write(w.data)
	return int64(n), err
}

type readerFromStub struct {
	bytes.Buffer
	readFromCalled bool
}

func (r *readerFromStub) ReadFrom(src io.Reader) (int64, error) {
	r.readFromCalled = true
	return r.Buffer.ReadFrom(src)
}

type noWriterToReader struct {
	data   []byte
	offset int
}

func (r *noWriterToReader) Read(p []byte) (int, error) {
	if r.offset >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.offset:])
	r.offset += n
	return n, nil
}

func TestCopyPrefersWriterTo(t *testing.T) {
	src := &writerToStub{data: []byte("hello world")}
	var dst bytes.Buffer

	n, err := Copy(&dst, src)
	if err != nil {
		t.Fatalf("Copy returned error: %v", err)
	}
	if n != int64(len(src.data)) {
		t.Fatalf("Copy returned %d, want %d", n, len(src.data))
	}
	if !src.writeToCalled {
		t.Fatalf("WriteTo was not used")
	}
	if src.readCalled {
		t.Fatalf("Read should not be called when WriteTo is available")
	}
	if got := dst.String(); got != string(src.data) {
		t.Fatalf("unexpected dst: %q", got)
	}
}

func TestCopyPrefersReaderFrom(t *testing.T) {
	src := &noWriterToReader{data: []byte("reader from data")}
	dst := &readerFromStub{}

	n, err := Copy(dst, src)
	if err != nil {
		t.Fatalf("Copy returned error: %v", err)
	}
	if n != int64(len("reader from data")) {
		t.Fatalf("Copy returned %d, want %d", n, len("reader from data"))
	}
	if !dst.readFromCalled {
		t.Fatalf("ReadFrom was not used")
	}
	if got := dst.String(); got != "reader from data" {
		t.Fatalf("unexpected dst: %q", got)
	}
}

func TestPipeBidirectional(t *testing.T) {
	aliceClient, aliceServer := net.Pipe()
	bobClient, bobServer := net.Pipe()

	done := make(chan error, 3)
	go func() {
		errA, errB := Pipe(aliceServer, bobServer, 0)
		if errA != nil && !errors.Is(errA, io.ErrClosedPipe) {
			done <- errA
			return
		}
		if errB != nil && !errors.Is(errB, io.ErrClosedPipe) {
			done <- errB
			return
		}
		done <- nil
	}()

	msgAB := []byte("hello bob")
	recvAB := make(chan []byte, 1)
	go func() {
		buf := make([]byte, len(msgAB))
		if _, err := io.ReadFull(bobClient, buf); err != nil {
			done <- err
			return
		}
		recvAB <- buf
	}()

	if _, err := aliceClient.Write(msgAB); err != nil {
		t.Fatalf("alice write: %v", err)
	}

	msgBA := []byte("hi alice")
	recvBA := make(chan []byte, 1)
	go func() {
		buf := make([]byte, len(msgBA))
		if _, err := io.ReadFull(aliceClient, buf); err != nil {
			done <- err
			return
		}
		recvBA <- buf
	}()

	if _, err := bobClient.Write(msgBA); err != nil {
		t.Fatalf("bob write: %v", err)
	}

	if got := <-recvAB; !bytes.Equal(got, msgAB) {
		t.Fatalf("alice->bob payload mismatch: %q", got)
	}
	if got := <-recvBA; !bytes.Equal(got, msgBA) {
		t.Fatalf("bob->alice payload mismatch: %q", got)
	}

	aliceClient.Close()
	bobClient.Close()

	if err := <-done; err != nil {
		t.Fatalf("pipe error: %v", err)
	}
}

func newTCPPair(t *testing.T) (*net.TCPConn, *net.TCPConn) {
	t.Helper()
	ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("ListenTCP: %v", err)
	}
	defer ln.Close()

	acceptCh := make(chan *net.TCPConn, 1)
	errCh := make(chan error, 1)
	go func() {
		c, err := ln.AcceptTCP()
		if err != nil {
			errCh <- err
			return
		}
		acceptCh <- c
	}()

	c1, err := net.DialTCP("tcp", nil, ln.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatalf("DialTCP: %v", err)
	}
	select {
	case c2 := <-acceptCh:
		t.Cleanup(func() {
			c1.Close()
			c2.Close()
		})
		return c1, c2
	case err := <-errCh:
		c1.Close()
		t.Fatalf("AcceptTCP: %v", err)
		return nil, nil
	}
}

func TestPipeCloseWaitImmediateHalfCloseAndFastReturn(t *testing.T) {
	aliceClient, aliceServer := newTCPPair(t)
	bobClient, bobServer := newTCPPair(t)

	pipeDone := make(chan struct{})
	go func() {
		defer close(pipeDone)
		Pipe(aliceServer, bobServer, 10)
	}()

	start := time.Now()
	req := []byte("request-before-half-close")
	if _, err := aliceClient.Write(req); err != nil {
		t.Fatalf("alice write: %v", err)
	}
	// CloseWrite from alice should propagate to bob immediately, not after 10s.
	if err := aliceClient.CloseWrite(); err != nil {
		t.Fatalf("alice CloseWrite: %v", err)
	}

	gotReq, err := io.ReadAll(bobClient)
	if err != nil {
		t.Fatalf("bob ReadAll: %v", err)
	}
	if !bytes.Equal(gotReq, req) {
		t.Fatalf("request mismatch: got %q want %q", gotReq, req)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("half-close EOF delayed by %v (expected immediate)", elapsed)
	}

	// Bob still replies after alice half-closed, then finishes cleanly.
	resp := []byte("response-after-half-close")
	if _, err := bobClient.Write(resp); err != nil {
		t.Fatalf("bob write: %v", err)
	}
	if err := bobClient.CloseWrite(); err != nil {
		t.Fatalf("bob CloseWrite: %v", err)
	}

	gotResp, err := io.ReadAll(aliceClient)
	if err != nil {
		t.Fatalf("alice ReadAll: %v", err)
	}
	if !bytes.Equal(gotResp, resp) {
		t.Fatalf("response mismatch: got %q want %q", gotResp, resp)
	}

	// Pipe must return promptly once both sides finish instead of sleeping closeWait=10s.
	select {
	case <-pipeDone:
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("Pipe lingered for %v despite both sides closing", elapsed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Pipe did not return promptly after both directions closed")
	}
}

func TestPipeCloseWaitForcesTeardownOnHalfOpenHang(t *testing.T) {
	aliceClient, aliceServer := newTCPPair(t)
	bobClient, bobServer := newTCPPair(t)
	defer bobClient.Close()

	pipeDone := make(chan struct{})
	start := time.Now()
	go func() {
		defer close(pipeDone)
		Pipe(aliceServer, bobServer, 1)
	}()

	// Alice closes immediately, while bob never writes or closes.
	aliceClient.Close()

	select {
	case <-pipeDone:
		if elapsed := time.Since(start); elapsed < 800*time.Millisecond || elapsed > 3*time.Second {
			t.Fatalf("unexpected teardown duration: %v", elapsed)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("Pipe hung indefinitely on half-open connection")
	}
}

type plainWriter struct {
	n int64
}

func (w *plainWriter) Write(p []byte) (int, error) {
	w.n += int64(len(p))
	return len(p), nil
}

func TestCopyTCPToPlainWriterUsesBufPool(t *testing.T) {
	payload := bytes.Repeat([]byte("a"), 64*1024)

	// Warm up pool.
	c1, c2 := newTCPPair(t)
	go func() {
		_, _ = c1.Write(payload)
		c1.CloseWrite()
	}()
	dst := &plainWriter{}
	n, err := Copy(dst, c2)
	if err != nil || n != int64(len(payload)) {
		t.Fatalf("Copy returned (%d, %v), want (%d, nil)", n, err, len(payload))
	}

	// Verify Copy from *net.TCPConn to non-TCP writer does not allocate a 32KB heap buffer.
	c3, c4 := newTCPPair(t)
	go func() {
		_, _ = c3.Write(payload)
		c3.CloseWrite()
	}()
	dst2 := &plainWriter{}
	allocs := testing.AllocsPerRun(1, func() {
		if _, err := Copy(dst2, c4); err != nil {
			t.Fatalf("Copy: %v", err)
		}
	})
	if allocs > 4 {
		t.Fatalf("expected pooled Copy with <= 4 allocs, got %v (possible unpooled 32KB fallback)", allocs)
	}
}

func BenchmarkCopyTCPToNonTCP(b *testing.B) {
	payload := bytes.Repeat([]byte("x"), 64*1024)
	ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		b.Fatal(err)
	}
	defer ln.Close()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		errCh := make(chan error, 1)
		go func() {
			s, err := ln.AcceptTCP()
			if err != nil {
				errCh <- err
				return
			}
			defer s.Close()
			_, err = s.Write(payload)
			s.CloseWrite()
			errCh <- err
		}()
		c, err := net.DialTCP("tcp", nil, ln.Addr().(*net.TCPAddr))
		if err != nil {
			b.Fatal(err)
		}
		dst := &plainWriter{}
		if _, err := Copy(dst, c); err != nil {
			c.Close()
			b.Fatal(err)
		}
		c.Close()
		if err := <-errCh; err != nil {
			b.Fatal(err)
		}
	}
}
