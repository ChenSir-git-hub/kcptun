// The MIT License (MIT)
//
// # Copyright (c) 2016 xtaci
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

package std

import (
	"io"
	"net"
	"sync"
	"time"
)

const (
	bufSize = 32768
)

// bufPool is a pool of byte slices used for io.Copy operations.
// Reusing buffers reduces GC pressure under high concurrency.
var bufPool = sync.Pool{
	New: func() interface{} {
		buf := make([]byte, bufSize)
		return &buf
	},
}

// onlyReader and onlyWriter hide io.WriterTo / io.ReaderFrom methods when
// delegating to io.CopyBuffer so the pooled buffer is actually used instead of
// falling back to net.TCPConn's internal io.Copy heap allocation.
type onlyReader struct{ io.Reader }
type onlyWriter struct{ io.Writer }

// Memory optimized io.Copy function specified for this library
func Copy(dst io.Writer, src io.Reader) (written int64, err error) {
	_, srcIsTCP := src.(*net.TCPConn)
	_, dstIsTCP := dst.(*net.TCPConn)

	// If the reader has a WriteTo method, use it unless it is a *net.TCPConn
	// copying to a non-TCP writer (which cannot splice and would fall back to
	// an unpooled 32KB io.Copy allocation).
	if wt, ok := src.(io.WriterTo); ok && (!srcIsTCP || dstIsTCP) {
		return wt.WriteTo(dst)
	}
	// Similarly, if the writer has a ReadFrom method, use it unless it is a
	// *net.TCPConn reading from a non-TCP reader.
	if rt, ok := dst.(io.ReaderFrom); ok && (!dstIsTCP || srcIsTCP) {
		return rt.ReadFrom(src)
	}

	// fallback to standard io.CopyBuffer with pooled buffer
	bufPtr := bufPool.Get().(*[]byte)
	defer bufPool.Put(bufPtr)
	return io.CopyBuffer(onlyWriter{dst}, onlyReader{src}, *bufPtr)
}

// closeWriter is an interface for connections that support half-close (CloseWrite).
// Both net.TCPConn and smux.Stream implement this interface.
type closeWriter interface {
	CloseWrite() error
}

// Pipe creates a general bidirectional pipe between two streams.
// It uses CloseWrite() for half-close to allow graceful shutdown:
// when one direction finishes, it immediately signals the peer that no more
// data will be sent while allowing the reverse direction up to closeWait
// seconds (when > 0) to finish draining before forcing teardown.
func Pipe(alice, bob io.ReadWriteCloser, closeWait int) (errA, errB error) {
	doneA := make(chan struct{})
	doneB := make(chan struct{})

	streamCopy := func(dst io.ReadWriteCloser, src io.ReadWriteCloser, err *error, done chan struct{}) {
		defer close(done)

		// write error directly to the *pointer
		_, *err = Copy(dst, src)

		// half-close: immediately signal the peer that we are done writing
		// use CloseWrite if available, otherwise fall back to Close
		if cw, ok := dst.(closeWriter); ok {
			cw.CloseWrite()
		} else {
			dst.Close()
		}
	}

	// start bidirectional stream copying
	// alice -> bob: read from alice, write to bob
	// bob -> alice: read from bob, write to alice
	go streamCopy(bob, alice, &errA, doneA) // alice->bob direction
	go streamCopy(alice, bob, &errB, doneB) // bob->alice direction

	// wait for the first direction to finish
	var second <-chan struct{}
	select {
	case <-doneA:
		second = doneB
	case <-doneB:
		second = doneA
	}

	// wait for the remaining direction, bounded by closeWait when configured
	if closeWait > 0 {
		timer := time.NewTimer(time.Duration(closeWait) * time.Second)
		select {
		case <-second:
			timer.Stop()
		case <-timer.C:
			alice.Close()
			bob.Close()
			<-second
		}
	} else {
		<-second
	}

	// fully close both connections after both directions are done
	alice.Close()
	bob.Close()

	return
}
