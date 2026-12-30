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
	"strconv"
	"strings"

	"github.com/pkg/errors"
)

type MultiPort struct {
	Host    string
	MinPort uint64
	MaxPort uint64
}

// ParseMultiPort parses a multiport listener or dialer address in the form
// "host:port" or "host:minport-maxport" (including bracketed IPv6 hosts and
// empty host ":port").
func ParseMultiPort(addr string) (*MultiPort, error) {
	colonIdx := strings.LastIndexByte(addr, ':')
	if colonIdx < 0 {
		return nil, errors.Errorf("malformed address:%v", addr)
	}
	// Reject bracketed IPv6 literals without a port, e.g. "[2001:db8::1]".
	if bracketIdx := strings.LastIndexByte(addr, ']'); bracketIdx > colonIdx {
		return nil, errors.Errorf("malformed address:%v", addr)
	}

	host := addr[:colonIdx]
	// Reject unbracketed IPv6 literals like "::1" where colons belong to the IP.
	if strings.Contains(host, ":") && (!strings.HasPrefix(host, "[") || !strings.HasSuffix(host, "]")) {
		return nil, errors.Errorf("malformed address:%v", addr)
	}

	portPart := addr[colonIdx+1:]
	if portPart == "" {
		return nil, errors.Errorf("malformed address:%v", addr)
	}

	minStr, maxStr, hasRange := strings.Cut(portPart, "-")
	minPort, err := parseStrictPort(minStr)
	if err != nil {
		return nil, errors.Errorf("invalid port range specified:%v", addr)
	}
	maxPort := minPort
	if hasRange {
		maxPort, err = parseStrictPort(maxStr)
		if err != nil {
			return nil, errors.Errorf("invalid port range specified:%v", addr)
		}
	}

	if (minPort > maxPort) || minPort > 65535 || maxPort > 65535 || minPort == 0 || maxPort == 0 {
		return nil, errors.Errorf("invalid port range specified: minport:%v -> maxport %v", minPort, maxPort)
	}

	return &MultiPort{
		Host:    host,
		MinPort: uint64(minPort),
		MaxPort: uint64(maxPort),
	}, nil
}

func parseStrictPort(s string) (int, error) {
	if len(s) == 0 || len(s) > 5 {
		return 0, errors.New("invalid port")
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, errors.New("invalid port")
		}
	}
	return strconv.Atoi(s)
}
