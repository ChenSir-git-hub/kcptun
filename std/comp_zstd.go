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
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/pkg/errors"
)

const (
	minZstdWindowMB = 1
	maxZstdWindowMB = 512
	// minCompatDecoderWindow ensures receivers with smaller default encoder
	// windows remain wire-compatible with legacy peers using the old 32MB default.
	// Decoder history memory is allocated lazily from the peer's frame header,
	// not upfront from this upper bound.
	minCompatDecoderWindow = 32 << 20
)

type zstdEncPoolKey struct {
	windowSize  int
	level       zstd.EncoderLevel
	concurrency int
}

type zstdDecPoolKey struct {
	maxWindow uint64
}

var (
	zstdEncPools sync.Map // map[zstdEncPoolKey]*sync.Pool
	zstdDecPools sync.Map // map[zstdDecPoolKey]*sync.Pool
)

func getZstdEncPool(key zstdEncPoolKey) *sync.Pool {
	if p, ok := zstdEncPools.Load(key); ok {
		return p.(*sync.Pool)
	}
	p, _ := zstdEncPools.LoadOrStore(key, &sync.Pool{})
	return p.(*sync.Pool)
}

func getZstdDecPool(key zstdDecPoolKey) *sync.Pool {
	if p, ok := zstdDecPools.Load(key); ok {
		return p.(*sync.Pool)
	}
	p, _ := zstdDecPools.LoadOrStore(key, &sync.Pool{})
	return p.(*sync.Pool)
}

// ValidateZstdParams validates CLI/JSON zstd settings so invalid options fail
// fast at startup rather than failing on every connection attempt.
func ValidateZstdParams(windowMB, level, concurrency int) error {
	if windowMB < minZstdWindowMB || windowMB > maxZstdWindowMB || (windowMB&(windowMB-1)) != 0 {
		return fmt.Errorf("zstdwindow must be a power of 2 between %d and %d (MB), got %d", minZstdWindowMB, maxZstdWindowMB, windowMB)
	}
	if _, err := zstdEncoderLevel(level); err != nil {
		return err
	}
	if concurrency < 1 {
		return fmt.Errorf("zstdconcurrency must be at least 1, got %d", concurrency)
	}
	return nil
}

func zstdEncoderLevel(level int) (zstd.EncoderLevel, error) {
	switch level {
	case 1:
		return zstd.SpeedFastest, nil
	case 2:
		return zstd.SpeedDefault, nil
	case 3:
		return zstd.SpeedBetterCompression, nil
	case 4:
		return zstd.SpeedBestCompression, nil
	default:
		return 0, fmt.Errorf("zstdlevel must be between 1 and 4, got %d", level)
	}
}

// ZstdStream is a net.Conn wrapper that compresses data using zstd.
type ZstdStream struct {
	conn net.Conn

	wMu     sync.Mutex
	w       *zstd.Encoder
	encPool *sync.Pool

	rMu     sync.Mutex
	r       *zstd.Decoder
	decPool *sync.Pool

	closeOnce sync.Once
	closeErr  error
}

func (c *ZstdStream) Read(p []byte) (n int, err error) {
	c.rMu.Lock()
	defer c.rMu.Unlock()
	if c.r == nil {
		return 0, io.ErrClosedPipe
	}
	return c.r.Read(p)
}

func (c *ZstdStream) Write(p []byte) (n int, err error) {
	c.wMu.Lock()
	defer c.wMu.Unlock()
	if c.w == nil {
		return 0, io.ErrClosedPipe
	}
	if _, err := c.w.Write(p); err != nil {
		return 0, errors.WithStack(err)
	}
	if err := c.w.Flush(); err != nil {
		return 0, errors.WithStack(err)
	}
	return len(p), nil
}

// WriteBuffers implements smux's scatter-gather writer interface to avoid
// per-frame buffer copies in smux.Session.sendLoop.
func (c *ZstdStream) WriteBuffers(v [][]byte) (n int, err error) {
	c.wMu.Lock()
	defer c.wMu.Unlock()
	if c.w == nil {
		return 0, io.ErrClosedPipe
	}
	for _, b := range v {
		if len(b) == 0 {
			continue
		}
		nw, err := c.w.Write(b)
		if err != nil {
			return 0, errors.WithStack(err)
		}
		n += nw
	}
	if err := c.w.Flush(); err != nil {
		return 0, errors.WithStack(err)
	}
	return n, nil
}

func (c *ZstdStream) Close() error {
	c.closeOnce.Do(func() {
		// Close the underlying connection first to immediately unblock any
		// in-flight Read or Write before reclaiming encoder/decoder state.
		c.closeErr = c.conn.Close()

		c.wMu.Lock()
		if c.w != nil {
			c.w.Reset(nil)
			c.encPool.Put(c.w)
			c.w = nil
		}
		c.wMu.Unlock()

		c.rMu.Lock()
		if c.r != nil {
			if err := c.r.Reset(nil); err == nil {
				c.decPool.Put(c.r)
			} else {
				c.r.Close()
			}
			c.r = nil
		}
		c.rMu.Unlock()
	})
	return c.closeErr
}

func (c *ZstdStream) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}

func (c *ZstdStream) RemoteAddr() net.Addr {
	return c.conn.RemoteAddr()
}

func (c *ZstdStream) SetDeadline(t time.Time) error {
	return c.conn.SetDeadline(t)
}

func (c *ZstdStream) SetReadDeadline(t time.Time) error {
	return c.conn.SetReadDeadline(t)
}

func (c *ZstdStream) SetWriteDeadline(t time.Time) error {
	return c.conn.SetWriteDeadline(t)
}

// NewZstdStream creates a new stream that compresses data using zstd.
// level: 1=SpeedFastest, 2=SpeedDefault, 3=SpeedBetterCompression, 4=SpeedBestCompression.
func NewZstdStream(conn net.Conn, windowSize int, level int, concurrency int) (*ZstdStream, error) {
	if windowSize < zstd.MinWindowSize || windowSize > zstd.MaxWindowSize || (windowSize&(windowSize-1)) != 0 {
		return nil, fmt.Errorf("zstd windowSize must be a power of 2 between %d and %d, got %d", zstd.MinWindowSize, zstd.MaxWindowSize, windowSize)
	}
	encoderLevel, err := zstdEncoderLevel(level)
	if err != nil {
		return nil, err
	}
	if concurrency < 1 {
		return nil, fmt.Errorf("zstd concurrency must be at least 1, got %d", concurrency)
	}

	encKey := zstdEncPoolKey{
		windowSize:  windowSize,
		level:       encoderLevel,
		concurrency: concurrency,
	}
	encPool := getZstdEncPool(encKey)

	var enc *zstd.Encoder
	if v := encPool.Get(); v != nil {
		enc = v.(*zstd.Encoder)
		enc.Reset(conn)
	} else {
		enc, err = zstd.NewWriter(conn,
			zstd.WithEncoderConcurrency(concurrency),
			zstd.WithEncoderLevel(encoderLevel),
			zstd.WithWindowSize(windowSize),
			zstd.WithLowerEncoderMem(true),
			zstd.WithEncoderCRC(false),
		)
		if err != nil {
			return nil, errors.Wrap(err, "zstd.NewWriter")
		}
	}

	decoderMaxWindow := uint64(windowSize)
	if decoderMaxWindow < minCompatDecoderWindow {
		decoderMaxWindow = minCompatDecoderWindow
	}
	decKey := zstdDecPoolKey{maxWindow: decoderMaxWindow}
	decPool := getZstdDecPool(decKey)

	var dec *zstd.Decoder
	if v := decPool.Get(); v != nil {
		dec = v.(*zstd.Decoder)
		if err := dec.Reset(conn); err != nil {
			dec.Close()
			dec = nil
		}
	}
	if dec == nil {
		dec, err = zstd.NewReader(conn,
			zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderMaxWindow(decoderMaxWindow),
		)
		if err != nil {
			enc.Reset(nil)
			encPool.Put(enc)
			return nil, errors.Wrap(err, "zstd.NewReader")
		}
	}

	return &ZstdStream{
		conn:    conn,
		w:       enc,
		encPool: encPool,
		r:       dec,
		decPool: decPool,
	}, nil
}
