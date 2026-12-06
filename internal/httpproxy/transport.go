package httpproxy

import (
	"bufio"
	"bytes"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/textproto"
	"strings"
)

const maxOriginHeaderBytes = 10 << 20

type originTransport struct {
	*http.Transport
}

func (t originTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	var conn *originConn
	trace := &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			conn, _ = info.Conn.(*originConn)
		},
		Got1xxResponse: func(_ int, interim textproto.MIMEHeader) error {
			header := http.Header(interim)
			removeConnectionOptions(header, header.Values("Connection"))
			for _, name := range []string{"Connection", "Keep-Alive", "Proxy-Connection", "Proxy-Authorization",
				"Proxy-Authenticate", "Proxy-Authentication-Info", "TE", "Trailer", "Transfer-Encoding", "Upgrade"} {
				header.Del(name)
			}
			return nil
		},
	}
	response, err := t.Transport.RoundTrip(request.WithContext(httptrace.WithClientTrace(request.Context(), trace)))
	if err == nil && conn != nil && response.Close && response.StatusCode != http.StatusSwitchingProtocols {
		removeConnectionOptions(response.Header, conn.connection)
	}
	return response, err
}

func removeConnectionOptions(header http.Header, values []string) {
	for _, value := range values {
		for name := range strings.SplitSeq(value, ",") {
			if name = strings.TrimSpace(name); name != "" {
				header.Del(name)
			}
		}
	}
}

// originConn records the final response's Connection options before net/http
// removes the header on connection close. The transport owns framing and
// delivers the original bytes. Each origin connection carries one request.
type originConn struct {
	net.Conn
	header     []byte
	lineStart  int
	connection []string
	finished   bool
}

func (c *originConn) Read(buf []byte) (int, error) {
	n, err := c.Conn.Read(buf)
	c.recordHeader(buf[:n])
	return n, err
}

func (c *originConn) recordHeader(data []byte) {
	for len(data) > 0 && !c.finished {
		newline := bytes.IndexByte(data, '\n')
		size := len(data)
		if newline >= 0 {
			size = newline + 1
		}
		if len(c.header)+size > maxOriginHeaderBytes {
			c.header = nil
			c.finished = true
			return
		}
		c.header = append(c.header, data[:size]...)
		data = data[size:]
		if newline < 0 {
			return
		}

		line := c.header[c.lineStart:]
		c.lineStart = len(c.header)
		if len(line) == 1 || (len(line) == 2 && line[0] == '\r') {
			c.finishHeader()
		}
	}
}

func (c *originConn) finishHeader() {
	reader := textproto.NewReader(bufio.NewReader(bytes.NewReader(c.header)))
	statusLine, _ := reader.ReadLine()
	_, rest, _ := strings.Cut(statusLine, " ")
	code, _, _ := strings.Cut(strings.TrimLeft(rest, " "), " ")
	if len(code) == 3 && code[0] == '1' && code != "101" {
		c.header = c.header[:0]
		c.lineStart = 0
		return
	}
	if header, err := reader.ReadMIMEHeader(); err == nil {
		c.connection = header.Values("Connection")
	}
	c.header = nil
	c.finished = true
}
