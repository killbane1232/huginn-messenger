package interfaces

import (
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

type huginnReadConn struct {
	entered chan struct{}
	done    chan struct{}
	once    sync.Once
}

func (c *huginnReadConn) Read([]byte) (int, error) {
	c.entered <- struct{}{}
	<-c.done
	return 0, io.EOF
}
func (c *huginnReadConn) Write(b []byte) (int, error)      { return len(b), nil }
func (c *huginnReadConn) Close() error                     { c.once.Do(func() { close(c.done) }); return nil }
func (c *huginnReadConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (c *huginnReadConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (c *huginnReadConn) SetDeadline(time.Time) error      { return nil }
func (c *huginnReadConn) SetReadDeadline(time.Time) error  { return nil }
func (c *huginnReadConn) SetWriteDeadline(time.Time) error { return nil }

func TestHuginnTCPStartDoesNotDuplicateConnectedReader(t *testing.T) {
	c := &huginnReadConn{entered: make(chan struct{}, 8), done: make(chan struct{})}
	tc, err := NewTCPClientInterface("test", "127.0.0.1", 1, false, false, false)
	if err != nil {
		t.Fatal(err)
	}
	tc.Mutex.Lock()
	tc.Enabled = true
	tc.Mutex.Unlock()
	defer tc.Stop()
	tc.onConnected(c)
	select {
	case <-c.entered:
	case <-time.After(time.Second):
		t.Fatal("reader did not start")
	}
	for i := 0; i < 3; i++ {
		if err := tc.Start(); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-c.entered:
		t.Fatal("Start launched a second reader on the same connection")
	case <-time.After(100 * time.Millisecond):
	}
}
