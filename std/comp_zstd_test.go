package std

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestValidateZstdParams(t *testing.T) {
	valid := [][3]int{
		{1, 1, 1},
		{4, 2, 1},
		{32, 4, 2},
		{512, 3, 4},
	}
	for _, tc := range valid {
		if err := ValidateZstdParams(tc[0], tc[1], tc[2]); err != nil {
			t.Errorf("ValidateZstdParams(%d, %d, %d) unexpected error: %v", tc[0], tc[1], tc[2], err)
		}
	}

	invalid := [][3]int{
		{0, 2, 1},
		{-4, 2, 1},
		{3, 2, 1},    // not a power of 2
		{1024, 2, 1}, // exceeds 512MB
		{4, 0, 1},    // level too low
		{4, 5, 1},    // level too high
		{4, 2, 0},    // concurrency < 1
		{4, 2, -1},
	}
	for _, tc := range invalid {
		if err := ValidateZstdParams(tc[0], tc[1], tc[2]); err == nil {
			t.Errorf("ValidateZstdParams(%d, %d, %d) expected error", tc[0], tc[1], tc[2])
		}
	}
}

func TestZstdStreamRoundTripAndWriteBuffers(t *testing.T) {
	// Run twice to exercise sync.Pool reuse via Reset.
	for iter := 0; iter < 2; iter++ {
		t.Run(fmt.Sprintf("iter_%d", iter), func(t *testing.T) {
			left, right := net.Pipe()
			w, err := NewZstdStream(left, 4<<20, 2, 1)
			if err != nil {
				t.Fatalf("NewZstdStream writer: %v", err)
			}
			r, err := NewZstdStream(right, 4<<20, 2, 1)
			if err != nil {
				w.Close()
				t.Fatalf("NewZstdStream reader: %v", err)
			}
			t.Cleanup(func() {
				w.Close()
				r.Close()
			})

			part1 := bytes.Repeat([]byte("zstd stream payload "), 64)
			hdr := []byte{2, 2, 0, 16, 1, 0, 0, 0}
			part2 := bytes.Repeat([]byte("scatter-gather body "), 32)
			expected := append(append(append([]byte(nil), part1...), hdr...), part2...)

			readErr := make(chan error, 1)
			go func() {
				buf := make([]byte, len(expected))
				if _, err := io.ReadFull(r, buf); err != nil {
					readErr <- fmt.Errorf("read: %w", err)
					return
				}
				if !bytes.Equal(buf, expected) {
					readErr <- fmt.Errorf("payload mismatch")
					return
				}
				readErr <- nil
			}()

			if n, err := w.Write(part1); err != nil || n != len(part1) {
				t.Fatalf("Write returned (%d, %v), want (%d, nil)", n, err, len(part1))
			}
			if n, err := w.WriteBuffers([][]byte{hdr, nil, part2}); err != nil || n != len(hdr)+len(part2) {
				t.Fatalf("WriteBuffers returned (%d, %v), want (%d, nil)", n, err, len(hdr)+len(part2))
			}

			if err := <-readErr; err != nil {
				t.Fatalf("reader error: %v", err)
			}
		})
	}
}

func TestZstdStreamLegacy32MBCompat(t *testing.T) {
	// Simulate an older peer sending with 32MB window & level 4 to a peer
	// configured with the new 4MB window & level 2 default.
	left, right := net.Pipe()
	legacySender, err := NewZstdStream(left, 32<<20, 4, 1)
	if err != nil {
		t.Fatalf("NewZstdStream legacy sender: %v", err)
	}
	newReceiver, err := NewZstdStream(right, 4<<20, 2, 1)
	if err != nil {
		legacySender.Close()
		t.Fatalf("NewZstdStream new receiver: %v", err)
	}
	defer legacySender.Close()
	defer newReceiver.Close()

	payload := bytes.Repeat([]byte("legacy-32mb-compat-data-"), 512)
	done := make(chan error, 1)
	go func() {
		buf := make([]byte, len(payload))
		if _, err := io.ReadFull(newReceiver, buf); err != nil {
			done <- err
			return
		}
		if !bytes.Equal(buf, payload) {
			done <- fmt.Errorf("payload mismatch")
			return
		}
		done <- nil
	}()

	if _, err := legacySender.Write(payload); err != nil {
		t.Fatalf("legacySender.Write: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("newReceiver read error: %v", err)
	}
}

func TestZstdStreamConcurrentCloseNoRaceAndNoLeak(t *testing.T) {
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	baseGoroutines := runtime.NumGoroutine()

	for i := 0; i < 8; i++ {
		left, right := net.Pipe()
		a, err := NewZstdStream(left, 1<<20, 2, 1)
		if err != nil {
			t.Fatalf("NewZstdStream a: %v", err)
		}
		b, err := NewZstdStream(right, 1<<20, 2, 1)
		if err != nil {
			a.Close()
			t.Fatalf("NewZstdStream b: %v", err)
		}

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			buf := make([]byte, 1024)
			for {
				if _, err := a.Read(buf); err != nil {
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			msg := bytes.Repeat([]byte("race-test"), 64)
			for {
				if _, err := a.Write(msg); err != nil {
					return
				}
			}
		}()

		// Concurrently read one chunk on b, then race Close() from multiple goroutines.
		go func() {
			buf := make([]byte, 512)
			_, _ = b.Read(buf)
		}()

		time.Sleep(5 * time.Millisecond)
		var closeWg sync.WaitGroup
		closeWg.Add(2)
		go func() {
			defer closeWg.Done()
			a.Close()
		}()
		go func() {
			defer closeWg.Done()
			a.Close()
			b.Close()
		}()

		done := make(chan struct{})
		go func() {
			wg.Wait()
			closeWg.Wait()
			close(done)
		}()

		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("ZstdStream concurrent Close deadlocked")
		}
	}

	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	afterGoroutines := runtime.NumGoroutine()
	if afterGoroutines > baseGoroutines+4 {
		t.Fatalf("possible goroutine leak: before=%d after=%d", baseGoroutines, afterGoroutines)
	}
}

func BenchmarkZstdStreamPooledLifecycle(b *testing.B) {
	payload := bytes.Repeat([]byte("kcptun benchmark zstd payload 0123456789 "), 64)
	readBuf := make([]byte, len(payload))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		left, right := net.Pipe()
		w, err := NewZstdStream(left, 4<<20, 2, 1)
		if err != nil {
			b.Fatal(err)
		}
		r, err := NewZstdStream(right, 4<<20, 2, 1)
		if err != nil {
			b.Fatal(err)
		}

		done := make(chan error, 1)
		go func() {
			_, err := io.ReadFull(r, readBuf)
			done <- err
		}()
		if _, err := w.Write(payload); err != nil {
			b.Fatal(err)
		}
		if err := <-done; err != nil {
			b.Fatal(err)
		}
		w.Close()
		r.Close()
	}
}
