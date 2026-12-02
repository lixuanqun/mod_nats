// Package esl is a minimal client for FreeSWITCH's Event Socket Layer in
// inbound mode (FreeSWITCH listens, we connect). It authenticates, runs
// api commands and delivers "event plain" notifications. It exists so the lab
// can (a) drive the remote PBX simulator of the demo and (b) give the ESL side
// of the benchmark a client with the same shape as the NATS side: one Go
// goroutine per in-flight request, latency measured around the round trip.
//
// mod_event_socket answers a connection's commands in order, so a connection
// is used by one request at a time; the caller creates one connection per
// concurrent request.
package esl

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Frame is one ESL message: headers plus the optional body.
type Frame struct {
	Headers map[string]string
	Body    []byte
}

// Get returns a header by name (case-insensitive), "" when absent.
func (f *Frame) Get(name string) string { return f.Headers[strings.ToLower(name)] }

// Event is a parsed "text/event-plain" notification.
type Event struct {
	Headers map[string]string
	Body    string
}

// Get returns an event header by name (case-insensitive), "" when absent.
func (e *Event) Get(name string) string { return e.Headers[strings.ToLower(name)] }

// APIError is an api command that answered "-ERR ..." / "-USAGE ...".
type APIError struct {
	Cmd  string
	Text string
}

func (e *APIError) Error() string { return fmt.Sprintf("esl api %q: %s", e.Cmd, e.Text) }

// Conn is an authenticated ESL connection.
type Conn struct {
	conn    net.Conn
	r       *bufio.Reader
	writeMu sync.Mutex
	cmdMu   sync.Mutex
	replies chan *Frame
	handler func(*Event)
	done    chan struct{}
	mu      sync.Mutex
	// read error that ended the reader (io.EOF after a disconnect notice)
	connReadErr error
}

// Dial connects, authenticates and starts the reader. handler receives every
// event enabled with SendEvents, in arrival order; it must not block.
func Dial(addr, password string, handler func(*Event)) (*Conn, error) {
	nc, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	c := &Conn{
		conn:    nc,
		r:       bufio.NewReaderSize(nc, 256<<10),
		replies: make(chan *Frame, 64),
		handler: handler,
		done:    make(chan struct{}),
	}
	_ = nc.SetDeadline(time.Now().Add(10 * time.Second))
	req, err := c.readFrame()
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("esl %s: no auth request: %w", addr, err)
	}
	if req.Get("Content-Type") != "auth/request" {
		nc.Close()
		return nil, fmt.Errorf("esl %s: unexpected first frame %q", addr, req.Get("Content-Type"))
	}
	if err := c.write("auth " + password); err != nil {
		nc.Close()
		return nil, err
	}
	rep, err := c.readFrame()
	if err != nil || !strings.HasPrefix(rep.Get("Reply-Text"), "+OK") {
		nc.Close()
		if err != nil {
			return nil, fmt.Errorf("esl %s: auth: %w", addr, err)
		}
		return nil, fmt.Errorf("esl %s: auth refused: %s", addr, rep.Get("Reply-Text"))
	}
	_ = nc.SetDeadline(time.Time{})
	go c.readLoop()
	return c, nil
}

func (c *Conn) write(cmd string) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_, err := c.conn.Write([]byte(cmd + "\n\n"))
	return err
}

func (c *Conn) readFrame() (*Frame, error) {
	f := &Frame{Headers: map[string]string{}}
	for {
		line, err := c.r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			break
		}
		if i := strings.Index(line, ":"); i > 0 {
			f.Headers[strings.ToLower(line[:i])] = strings.TrimSpace(line[i+1:])
		}
	}
	if n, err := strconv.Atoi(f.Get("Content-Length")); n > 0 && err == nil {
		f.Body = make([]byte, n)
		if _, err := io.ReadFull(c.r, f.Body); err != nil {
			return nil, err
		}
	}
	return f, nil
}

func (c *Conn) readLoop() {
	defer func() {
		c.mu.Lock()
		if c.connReadErr == nil {
			c.connReadErr = io.EOF
		}
		c.mu.Unlock()
		close(c.done)
		c.conn.Close()
	}()
	for {
		f, err := c.readFrame()
		if err != nil {
			// io.EOF after a disconnect notice, or any socket error: the
			// connection is gone either way
			c.mu.Lock()
			c.connReadErr = err
			c.mu.Unlock()
			return
		}
		switch f.Get("Content-Type") {
		case "command/reply", "api/response":
			select {
			case c.replies <- f:
			default:
				// a reply nobody waits for (a timed-out command): poison the connection
				c.mu.Lock()
				c.connReadErr = errors.New("esl: unmatched reply")
				c.mu.Unlock()
				return
			}
		case "text/disconnect-notice":
			return
		case "text/event-plain":
			if c.handler != nil {
				c.handler(&Event{Headers: parseEventHeaders(string(f.Body)), Body: eventBody(string(f.Body))})
			}
		}
	}
}

func parseEventHeaders(text string) map[string]string {
	h := map[string]string{}
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimRight(line, "\r")
		if line == "" {
			break
		}
		if i := strings.Index(line, ":"); i > 0 {
			h[strings.ToLower(line[:i])] = strings.TrimSpace(line[i+1:])
		}
	}
	return h
}

func eventBody(text string) string {
	if i := strings.Index(text, "\n\n"); i >= 0 {
		return strings.TrimLeft(text[i+2:], "\n")
	}
	return ""
}

// API runs "api <cmd>" and returns the body. A "-ERR"/"-USAGE" body is
// returned as *APIError. The command must not outlive timeout, or the
// connection is closed.
func (c *Conn) API(cmd string, timeout time.Duration) (string, error) {
	c.cmdMu.Lock()
	defer c.cmdMu.Unlock()
	if err := c.write("api " + cmd); err != nil {
		return "", err
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case f := <-c.replies:
		body := string(f.Body)
		if strings.HasPrefix(body, "-ERR") || strings.HasPrefix(body, "-USAGE") {
			return body, &APIError{Cmd: cmd, Text: body}
		}
		return body, nil
	case <-timer.C:
		c.conn.Close()
		return "", fmt.Errorf("esl api %q: no reply within %s", cmd, timeout)
	case <-c.done:
		c.mu.Lock()
		e := c.connReadErr
		c.mu.Unlock()
		if e == nil || errors.Is(e, io.EOF) {
			e = errors.New("connection closed")
		}
		return "", e
	}
}

// Send runs a non-api command ("event plain ...", "log ...", ...) and returns
// the Reply-Text.
func (c *Conn) Send(cmd string) (string, error) {
	c.cmdMu.Lock()
	defer c.cmdMu.Unlock()
	if err := c.write(cmd); err != nil {
		return "", err
	}
	select {
	case f := <-c.replies:
		return f.Get("Reply-Text"), nil
	case <-time.After(10 * time.Second):
		c.conn.Close()
		return "", fmt.Errorf("esl %q: no reply", cmd)
	case <-c.done:
		return "", errors.New("esl: connection closed")
	}
}

// Close closes the connection.
func (c *Conn) Close() error { return c.conn.Close() }
