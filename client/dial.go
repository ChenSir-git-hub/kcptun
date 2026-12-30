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

package main

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"net"

	"github.com/pkg/errors"
	kcp "github.com/xtaci/kcp-go/v5"
	"github.com/xtaci/kcptun/std"
	"github.com/xtaci/tcpraw"
)

// dial establishes a connection to the configured remote endpoint.
func dial(config *Config, mp *std.MultiPort, block kcp.BlockCrypt) (*kcp.UDPSession, error) {
	port := mp.MinPort
	if mp.MaxPort > mp.MinPort {
		// Pick a random destination port within the configured range.
		var randport uint64
		if err := binary.Read(rand.Reader, binary.LittleEndian, &randport); err != nil {
			return nil, err
		}
		port = mp.MinPort + randport%(mp.MaxPort-mp.MinPort+1)
	}

	remoteAddr := fmt.Sprintf("%v:%v", mp.Host, port)

	// Use tcpraw to emulate a TCP transport when requested.
	if config.TCP {
		// Resolve once so tcpraw.Dial and kcp.NewConn4 always target the same IP
		// even when the hostname uses round-robin DNS.
		tcpaddr, err := net.ResolveTCPAddr("tcp", remoteAddr)
		if err != nil {
			return nil, errors.WithStack(err)
		}

		conn, err := tcpraw.Dial("tcp", tcpaddr.String())
		if err != nil {
			return nil, errors.Wrap(err, "tcpraw.Dial()")
		}

		udpaddr := &net.UDPAddr{
			IP:   tcpaddr.IP,
			Port: tcpaddr.Port,
			Zone: tcpaddr.Zone,
		}

		var convid uint32
		if err := binary.Read(rand.Reader, binary.LittleEndian, &convid); err != nil {
			conn.Close()
			return nil, errors.Wrap(err, "read convid")
		}

		kcpConn, err := kcp.NewConn4(convid, udpaddr, block, config.DataShard, config.ParityShard, true, conn)
		if err != nil {
			conn.Close()
			return nil, errors.Wrap(err, "kcp.NewConn4()")
		}
		return kcpConn, nil
	}

	// Otherwise fall back to the standard UDP dialing path.
	return kcp.DialWithOptions(remoteAddr, block, config.DataShard, config.ParityShard)
}
