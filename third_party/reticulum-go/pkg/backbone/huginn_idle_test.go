package backbone

import (
	"sync"
	"testing"
	"time"
)

type observedPoller struct {
	poller
	entered  chan struct{}
	returned chan struct{}
	resume   <-chan struct{}
	once     sync.Once
}

func (p *observedPoller) Wait(timeoutMs int) ([]pollEvent, error) {
	p.once.Do(func() { close(p.entered) })
	if p.resume != nil {
		<-p.resume
	}
	events, err := p.poller.Wait(timeoutMs)
	select {
	case p.returned <- struct{}{}:
	default:
	}
	return events, err
}

func TestHubIdleWaitAndShutdown(t *testing.T) {
	for _, backend := range testableBackends(t) {
		if backend == BackendGo {
			continue // The Go backend has no hub event loop.
		}
		t.Run(string(backend), func(t *testing.T) {
			h, p := newObservedHub(t, backend, nil)
			t.Cleanup(func() { closeHubWithin(t, h) })
			waitForPoll(t, p)
			select {
			case <-p.returned:
				t.Fatal("idle event loop woke without a socket event or shutdown")
			case <-time.After(100 * time.Millisecond):
			}
			closeHubWithin(t, h)
		})
	}
}

func TestHubShutdownBeforeKernelWait(t *testing.T) {
	for _, backend := range testableBackends(t) {
		if backend == BackendGo {
			continue
		}
		t.Run(string(backend), func(t *testing.T) {
			resume := make(chan struct{})
			var resumeOnce sync.Once
			release := func() { resumeOnce.Do(func() { close(resume) }) }
			h, p := newObservedHub(t, backend, resume)
			t.Cleanup(func() {
				release()
				closeHubWithin(t, h)
			})
			waitForPoll(t, p)
			done := make(chan struct{})
			go func() {
				h.Close()
				close(done)
			}()
			select {
			case <-h.stop:
			case <-time.After(2 * time.Second):
				t.Fatal("shutdown did not start")
			}
			// Close has started while the event loop is paused immediately before
			// its kernel wait. The wakeup must remain observable after resuming.
			release()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("shutdown wakeup was lost before kernel wait")
			}
		})
	}
}

func newObservedHub(t *testing.T, backend Backend, resume <-chan struct{}) (*Hub, *observedPoller) {
	t.Helper()
	p, err := newPoller(backend)
	if err != nil {
		t.Fatal(err)
	}
	observed := &observedPoller{
		poller: p, entered: make(chan struct{}), returned: make(chan struct{}, 1), resume: resume,
	}
	h, err := newHubWithPoller(backend, observed)
	if err != nil {
		t.Fatal(err)
	}
	return h, observed
}

func waitForPoll(t *testing.T, p *observedPoller) {
	t.Helper()
	select {
	case <-p.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("event loop did not enter its wait")
	}
}

func closeHubWithin(t *testing.T, h *Hub) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		h.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Error("hub shutdown did not wake the idle event loop")
	}
}
