// SPDX-FileCopyrightText: 2026 The Pion community <https://pion.ly>
// SPDX-License-Identifier: MIT

// Package netctx wraps common net interfaces using context.Context.
package netctx

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"time"
)

// ErrClosing is returned on Write to closed connection.
var ErrClosing = errors.New("use of closed network connection")

// Reader is an interface for context controlled reader.
type Reader interface {
	ReadContext(context.Context, []byte) (int, error)
}

// Writer is an interface for context controlled writer.
type Writer interface {
	WriteContext(context.Context, []byte) (int, error)
}

// ReadWriter is a composite of ReadWriter.
type ReadWriter interface {
	Reader
	Writer
}

// Conn is a wrapper of net.Conn using context.Context.
type Conn interface {
	Reader
	Writer
	io.Closer
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	Conn() net.Conn
}

type conn struct {
	nextConn  net.Conn
	closed    chan struct{}
	closeOnce sync.Once
	readMu    sync.Mutex
	writeMu   sync.Mutex
}

var veryOld = time.Unix(0, 1) //nolint:gochecknoglobals

// NewConn creates a new Conn wrapping given net.Conn.
func NewConn(netConn net.Conn) Conn {
	c := &conn{
		nextConn: netConn,
		closed:   make(chan struct{}),
	}

	return c
}

// ReadContext reads data from the connection.
// Unlike net.Conn.Read(), the provided context is used to control timeout.
func (c *conn) ReadContext(ctx context.Context, b []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()

	select {
	case <-c.closed:
		return 0, net.ErrClosed
	default:
	}
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}

	stop := cancelOnDone(ctx, c.nextConn, c.nextConn.SetReadDeadline)
	n, err := c.nextConn.Read(b)

	return n, stop(n, err)
}

// WriteContext writes data to the connection.
// Unlike net.Conn.Write(), the provided context is used to control timeout.
func (c *conn) WriteContext(ctx context.Context, b []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	select {
	case <-c.closed:
		return 0, ErrClosing
	default:
	}
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}

	stop := cancelOnDone(ctx, c.nextConn, c.nextConn.SetWriteDeadline)
	n, err := c.nextConn.Write(b)

	return n, stop(n, err)
}

// cancelOnDone moves the deadline into the past once ctx is done, so a
// blocked call returns. The returned function undoes that after the call
// and picks the error to report.
func cancelOnDone(
	ctx context.Context, nextConn net.Conn, setDeadline func(time.Time) error,
) func(int, error) error {
	var wg sync.WaitGroup
	var canceled, closed bool
	wg.Add(1)
	// Preserve existing deadlines until the context actually cancels the operation.
	detachDeadline := context.AfterFunc(ctx, func() {
		defer wg.Done()
		canceled = true
		if err := setDeadline(veryOld); err != nil {
			// Close instead of leaving the call blocked. c.Close would
			// deadlock here because it waits for the I/O lock.
			_ = nextConn.Close()
			closed = true
		}
	})

	return func(n int, err error) error {
		var setDeadlineErr error
		if !detachDeadline() {
			wg.Wait()
			if !closed {
				setDeadlineErr = setDeadline(time.Time{})
			}
		}

		// Preserve I/O that has already made progress, but report a partial
		// transfer cut short by the cancellation as the context error.
		if ctxErr := ctx.Err(); ctxErr != nil && (n == 0 || canceled && errors.Is(err, os.ErrDeadlineExceeded)) {
			err = ctxErr
		}

		if setDeadlineErr != nil {
			err = errors.Join(err, setDeadlineErr)
		}

		return err
	}
}

// Close closes the connection.
// Any blocked ReadContext or WriteContext operations will be unblocked and
// return errors.
func (c *conn) Close() error {
	err := c.nextConn.Close()
	c.closeOnce.Do(func() {
		c.writeMu.Lock()
		c.readMu.Lock()
		close(c.closed)
		c.readMu.Unlock()
		c.writeMu.Unlock()
	})

	return err
}

// LocalAddr returns the local network address, if known.
func (c *conn) LocalAddr() net.Addr {
	return c.nextConn.LocalAddr()
}

// LocalAddr returns the local network address, if known.
func (c *conn) RemoteAddr() net.Addr {
	return c.nextConn.RemoteAddr()
}

// Conn returns the underlying net.Conn.
func (c *conn) Conn() net.Conn {
	return c.nextConn
}
