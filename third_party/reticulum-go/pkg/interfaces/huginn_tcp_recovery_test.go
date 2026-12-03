package interfaces

import (
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// Delay the old reader's EOF until its replacement has been installed.
type huginnDelayedEOF struct {
	huginnReadConn
	release chan struct{}
}

func TestHuginnTCPRetriesFailureDuringConnectCallback(t *testing.T) {
	done := make(chan struct{})
	defer close(done)
	connected := make(chan struct{}, 1)
	var attempts atomic.Int32
	var driver *reconnectDriver
	driver = newReconnectDriver("", -1, done, func() (net.Conn, error) {
		attempts.Add(1)
		local, remote := net.Pipe()
		remote.Close()
		return local, nil
	}, func(conn net.Conn) {
		conn.Close()
		if attempts.Load() == 1 {
			// The socket can fail while onConnected starts its reader or sends
			// tunnel synthesis, before run has cleared its reconnecting flag.
			driver.notifyFailure()
		} else {
			connected <- struct{}{}
		}
	})
	driver.start()
	select {
	case <-connected:
	case <-time.After(time.Second):
		t.Fatal("connection failure was lost while the dial loop was finishing")
	}
}

func (c *huginnDelayedEOF) Read([]byte) (int, error) {
	c.entered <- struct{}{}
	<-c.release
	return 0, io.EOF
}

func TestHuginnOldTCPReaderCannotCloseReplacement(t *testing.T) {
	tc, _ := NewTCPClientInterface("replacement", "127.0.0.1", 1, false, false, false)
	defer tc.Stop()
	old := &huginnDelayedEOF{
		huginnReadConn: huginnReadConn{entered: make(chan struct{}, 1), done: make(chan struct{})},
		release:        make(chan struct{}),
	}
	tc.adoptConn(old)
	finished := make(chan struct{})
	go func() { tc.readLoop(); close(finished) }()
	<-old.entered
	tc.teardownConn()
	replacement, remote := net.Pipe()
	defer remote.Close()
	tc.adoptConn(replacement)
	close(old.release)
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("old reader did not exit")
	}
	tc.Mutex.RLock()
	connected := tc.conn == replacement && tc.Online
	tc.Mutex.RUnlock()
	if !connected {
		t.Fatal("late EOF from old socket disconnected its replacement")
	}
}

type huginnDeadlineConn struct {
	net.Conn
	deadline time.Time
}

func (c *huginnDeadlineConn) SetWriteDeadline(deadline time.Time) error {
	c.deadline = deadline
	if !deadline.IsZero() {
		// Exercise an actual blocked socket without waiting the production limit.
		deadline = time.Now().Add(20 * time.Millisecond)
	}
	return c.Conn.SetWriteDeadline(deadline)
}

func TestHuginnTCPWriteToSleepingPeerIsBounded(t *testing.T) {
	local, remote := net.Pipe()
	defer remote.Close()
	conn := &huginnDeadlineConn{Conn: local}
	tc, _ := NewTCPClientInterface("sleeping", "127.0.0.1", 1, false, false, false)
	tc.initiator = false
	tc.adoptConn(conn)
	defer tc.Stop()
	result := make(chan error, 1)
	go func() { result <- tc.ProcessOutgoing([]byte("keepalive")) }()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("write to non-reading peer succeeded")
		}
		if conn.deadline.IsZero() || conn.deadline.After(time.Now().Add(time.Minute)) {
			t.Fatal("missing or excessive write deadline")
		}
	case <-time.After(time.Second):
		remote.Close()
		<-result
		t.Fatal("blocked TCP write prevents reconnect and shutdown")
	}
}
