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

// Package qmptest is a scripted QMP server on a unix socket, for tests
// of code that drives qemu-storage-daemon.
package qmptest

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"os"
	"sync"
	"time"

	"github.com/cockroachdb/errors"

	"github.com/cozystack/blockstor/pkg/qsd/qmp"
)

// Handler answers one command. A nil *qmp.Error means success with ret
// as the "return" value (nil becomes {}).
type Handler func(args json.RawMessage) (ret any, qerr *qmp.Error)

// Call is one command the server received.
type Call struct {
	Command string
	Args    json.RawMessage
}

// Server is a fake QMP endpoint. Commands without a handler succeed
// with an empty return, except "quit", which replies and then closes
// the connection and calls OnQuit.
type Server struct {
	ln net.Listener

	mu       sync.Mutex
	handlers map[string]Handler
	calls    []Call
	conns    map[net.Conn]struct{}

	// OnQuit runs after the reply to "quit" was written.
	OnQuit     func()
	noGreeting bool
}

type wireCommand struct {
	Execute   string          `json:"execute"`
	Arguments json.RawMessage `json:"arguments"`
	ID        json.RawMessage `json:"id"`
}

// Listen starts a server on the unix socket path.
func Listen(ctx context.Context, path string) (*Server, error) {
	var lc net.ListenConfig

	ln, err := lc.Listen(ctx, "unix", path)
	if err != nil {
		return nil, errors.Wrap(err, "qmptest: listen")
	}

	srv := &Server{ln: ln, handlers: map[string]Handler{}, conns: map[net.Conn]struct{}{}}

	go srv.accept()

	return srv, nil
}

// Handle installs h for command.
func (s *Server) Handle(command string, h Handler) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.handlers[command] = h
}

// BreakGreeting makes the server send a non-QMP first message.
func (s *Server) BreakGreeting() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.noGreeting = true
}

// Calls returns the commands received so far, qmp_capabilities included.
func (s *Server) Calls() []Call {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]Call(nil), s.calls...)
}

// Commands returns the names of the commands received so far.
func (s *Server) Commands() []string {
	calls := s.Calls()
	out := make([]string, 0, len(calls))

	for _, c := range calls {
		out = append(out, c.Command)
	}

	return out
}

// Emit sends an event to every connected client.
func (s *Server) Emit(name string, data any) {
	buf, _ := json.Marshal(map[string]any{
		"event":     name,
		"data":      data,
		"timestamp": map[string]int64{"seconds": time.Now().Unix(), "microseconds": 0},
	})

	s.mu.Lock()
	defer s.mu.Unlock()

	for conn := range s.conns {
		_, _ = conn.Write(append(buf, '\n'))
	}
}

// Close stops listening and drops every connection.
func (s *Server) Close() {
	_ = s.ln.Close()

	s.mu.Lock()
	defer s.mu.Unlock()

	for conn := range s.conns {
		_ = conn.Close()
	}
}

func (s *Server) accept() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}

		s.mu.Lock()
		s.conns[conn] = struct{}{}
		s.mu.Unlock()

		go s.serve(conn)
	}
}

func (s *Server) serve(conn net.Conn) {
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()

		_ = conn.Close()
	}()

	greeting := `{"QMP": {"version": {"qemu": {"major": 10, "minor": 0, "micro": 13}}, "capabilities": []}}`
	s.mu.Lock()
	broken := s.noGreeting
	s.mu.Unlock()

	if broken {
		greeting = `{"hello": 1}`
	}

	s.write(conn, []byte(greeting))

	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		var cmd wireCommand

		if json.Unmarshal(scanner.Bytes(), &cmd) != nil {
			continue
		}

		if s.answer(conn, &cmd) {
			return
		}
	}
}

// answer replies to one command and reports whether the connection
// must end.
func (s *Server) answer(conn net.Conn, cmd *wireCommand) bool {
	s.mu.Lock()
	s.calls = append(s.calls, Call{Command: cmd.Execute, Args: cmd.Arguments})
	handler := s.handlers[cmd.Execute]
	s.mu.Unlock()

	var (
		ret  any = map[string]any{}
		qerr *qmp.Error
	)

	if handler != nil {
		ret, qerr = handler(cmd.Arguments)
		if ret == nil {
			ret = map[string]any{}
		}
	}

	resp := map[string]any{"id": cmd.ID}
	if qerr != nil {
		resp["error"] = qerr
	} else {
		resp["return"] = ret
	}

	buf, _ := json.Marshal(resp)
	s.write(conn, buf)

	if cmd.Execute != "quit" {
		return false
	}

	if s.OnQuit != nil {
		s.OnQuit()
	}

	return true
}

func (s *Server) write(conn net.Conn, buf []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()

	_, _ = conn.Write(append(buf, '\n'))
}

// ShortTempDir returns a fresh directory with a path short enough for a
// unix socket (sun_path is 104 bytes on macOS, 108 on Linux), which
// testing.T.TempDir does not guarantee. The caller removes it.
func ShortTempDir() (string, error) {
	dir, err := os.MkdirTemp("", "qsd")
	if err != nil {
		return "", errors.Wrap(err, "qmptest: temp dir")
	}

	return dir, nil
}
