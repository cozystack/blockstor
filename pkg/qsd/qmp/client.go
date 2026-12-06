// SPDX-License-Identifier: Apache-2.0

/*
Copyright 2026 Cozystack contributors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package qmp is a small client for the QEMU Machine Protocol over a
// unix socket, as spoken by qemu-storage-daemon's control monitor.
//
// The protocol is line-delimited JSON. After connecting the server
// sends a greeting; the client must send qmp_capabilities before any
// other command. Commands carry an "id" that the server echoes in the
// matching "return" or "error"; asynchronous "event" messages can
// arrive at any time between them. This package was written from the
// QMP specification (docs/interop/qmp-spec) and the QAPI schema only.
package qmp

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/errors"
)

// Event names the storage daemon emits that blockstor reacts to.
const (
	EventBlockWriteThreshold = "BLOCK_WRITE_THRESHOLD"
	EventBlockExportDeleted  = "BLOCK_EXPORT_DELETED"
	EventShutdown            = "SHUTDOWN"
)

// eventBuffer is how many events may wait for a reader before the
// client starts dropping them. Events are rare (one write threshold per
// extension, one export deletion per detach); a reader that falls this
// far behind has stopped reading, and the client must not block the
// command path on it.
const eventBuffer = 64

// maxLine bounds one JSON message. query-named-block-nodes on a small
// graph is a few KiB; 4 MiB leaves room for large graphs.
const maxLine = 4 << 20

var (
	// ErrClosed is returned for commands issued on, or pending on, a
	// connection that is gone.
	ErrClosed = errors.New("qmp: connection closed")
	// ErrNoGreeting is returned when the server's first message is not
	// a QMP greeting.
	ErrNoGreeting = errors.New("qmp: no greeting from server")
)

// Error is a command failure reported by the server.
type Error struct {
	Class string `json:"class"`
	Desc  string `json:"desc"`
}

func (e *Error) Error() string {
	return "qmp: " + e.Class + ": " + e.Desc
}

// Event is one asynchronous message from the server.
type Event struct {
	Name string
	Data json.RawMessage
	Time time.Time
}

type timestamp struct {
	Seconds      int64 `json:"seconds"`
	Microseconds int64 `json:"microseconds"`
}

// message is the union of everything the server sends.
//
//nolint:tagliatelle // the greeting key is spelled "QMP" by the protocol.
type message struct {
	QMP       json.RawMessage `json:"QMP,omitempty"`
	ID        *uint64         `json:"id,omitempty"`
	Return    json.RawMessage `json:"return,omitempty"`
	Error     *Error          `json:"error,omitempty"`
	Event     string          `json:"event,omitempty"`
	Data      json.RawMessage `json:"data,omitempty"`
	Timestamp *timestamp      `json:"timestamp,omitempty"`
}

type request struct {
	Execute   string `json:"execute"`
	Arguments any    `json:"arguments,omitempty"`
	ID        uint64 `json:"id"`
}

type reply struct {
	ret json.RawMessage
	err error
}

// Client is a QMP connection. It is safe for concurrent use.
type Client struct {
	conn    net.Conn
	writeMu sync.Mutex
	nextID  atomic.Uint64

	mu      sync.Mutex
	pending map[uint64]chan reply
	err     error

	events  chan Event
	dropped atomic.Uint64
	done    chan struct{}
}

// Dial connects to the QMP socket at path, reads the greeting and
// negotiates capabilities. The context bounds the whole handshake.
func Dial(ctx context.Context, path string) (*Client, error) {
	var dialer net.Dialer

	conn, err := dialer.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, errors.Wrapf(err, "qmp: dial %s", path)
	}

	cli, err := handshake(ctx, conn)
	if err != nil {
		_ = conn.Close()

		return nil, err
	}

	return cli, nil
}

func handshake(ctx context.Context, conn net.Conn) (*Client, error) {
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetReadDeadline(deadline)
	}

	reader := bufio.NewReaderSize(conn, maxLine)

	line, err := reader.ReadBytes('\n')
	if err != nil {
		return nil, errors.Wrap(err, "qmp: read greeting")
	}

	var greet message

	err = json.Unmarshal(line, &greet)
	if err != nil || len(greet.QMP) == 0 {
		return nil, errors.Wrapf(ErrNoGreeting, "got %q", line)
	}

	_ = conn.SetReadDeadline(time.Time{})

	cli := &Client{
		conn:    conn,
		pending: map[uint64]chan reply{},
		events:  make(chan Event, eventBuffer),
		done:    make(chan struct{}),
	}

	go cli.readLoop(reader)

	err = cli.Execute(ctx, "qmp_capabilities", nil, nil)
	if err != nil {
		_ = cli.Close()

		return nil, err
	}

	return cli, nil
}

// Events returns the channel of asynchronous events. It is closed when
// the connection ends. Events that arrive while the channel is full are
// dropped and counted in Dropped.
func (c *Client) Events() <-chan Event { return c.events }

// Dropped returns how many events were discarded because nobody read
// the Events channel.
func (c *Client) Dropped() uint64 { return c.dropped.Load() }

// Done is closed when the connection ends, for whatever reason.
func (c *Client) Done() <-chan struct{} { return c.done }

// Err returns why the connection ended, or nil while it is up.
func (c *Client) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.err
}

// Close ends the connection. Pending commands fail with ErrClosed.
func (c *Client) Close() error {
	err := c.conn.Close()
	<-c.done

	if err != nil {
		return errors.Wrap(err, "qmp: close")
	}

	return nil
}

// Execute runs one command. args is marshalled as the "arguments"
// object (nil for none); the "return" value is unmarshalled into out
// unless out is nil. A server-side failure is returned as *Error.
func (c *Client) Execute(ctx context.Context, command string, args, out any) error {
	ret, err := c.execute(ctx, command, args)
	if err != nil {
		return err
	}

	if out == nil || len(ret) == 0 {
		return nil
	}

	err = json.Unmarshal(ret, out)
	if err != nil {
		return errors.Wrapf(err, "qmp: decode %s return", command)
	}

	return nil
}

func (c *Client) execute(ctx context.Context, command string, args any) (json.RawMessage, error) {
	reqID := c.nextID.Add(1)
	replyCh := make(chan reply, 1)

	c.mu.Lock()
	if c.err != nil {
		err := c.err
		c.mu.Unlock()

		return nil, err
	}

	c.pending[reqID] = replyCh
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		delete(c.pending, reqID)
		c.mu.Unlock()
	}()

	buf, err := json.Marshal(request{Execute: command, Arguments: args, ID: reqID})
	if err != nil {
		return nil, errors.Wrapf(err, "qmp: encode %s", command)
	}

	err = c.write(ctx, append(buf, '\n'))
	if err != nil {
		return nil, errors.Wrapf(err, "qmp: send %s", command)
	}

	select {
	case rep := <-replyCh:
		return rep.ret, rep.err
	case <-ctx.Done():
		return nil, errors.Wrapf(ctx.Err(), "qmp: %s", command)
	}
}

func (c *Client) write(ctx context.Context, buf []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if deadline, ok := ctx.Deadline(); ok {
		_ = c.conn.SetWriteDeadline(deadline)

		defer func() { _ = c.conn.SetWriteDeadline(time.Time{}) }()
	}

	_, err := c.conn.Write(buf)
	if err != nil {
		return errors.Wrap(err, "write")
	}

	return nil
}

func (c *Client) readLoop(reader *bufio.Reader) {
	var loopErr error

	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			c.dispatch(line)
		}

		if err != nil {
			loopErr = err

			break
		}
	}

	c.shutdown(loopErr)
}

func (c *Client) dispatch(line []byte) {
	var msg message

	if json.Unmarshal(line, &msg) != nil {
		return
	}

	switch {
	case msg.Event != "":
		c.deliverEvent(&msg)
	case msg.ID != nil:
		c.mu.Lock()
		replyCh := c.pending[*msg.ID]
		c.mu.Unlock()

		if replyCh == nil {
			return
		}

		rep := reply{ret: msg.Return}
		if msg.Error != nil {
			rep = reply{err: msg.Error}
		}

		select {
		case replyCh <- rep:
		default:
		}
	}
}

func (c *Client) deliverEvent(msg *message) {
	event := Event{Name: msg.Event, Data: msg.Data}
	if msg.Timestamp != nil {
		event.Time = time.Unix(msg.Timestamp.Seconds, msg.Timestamp.Microseconds*int64(time.Microsecond))
	}

	select {
	case c.events <- event:
	default:
		c.dropped.Add(1)
	}
}

func (c *Client) shutdown(cause error) {
	c.mu.Lock()
	c.err = errors.Wrapf(ErrClosed, "%v", cause)

	for _, replyCh := range c.pending {
		select {
		case replyCh <- reply{err: c.err}:
		default:
		}
	}

	clear(c.pending)
	c.mu.Unlock()

	close(c.events)
	close(c.done)
}
