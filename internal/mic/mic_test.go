package mic

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go-audio-sharer/internal/audio"
	"go-audio-sharer/internal/udpstream"
)

type mockSwitcher struct {
	mu           sync.Mutex
	switchCalls  int
	restoreCalls int
	switched     bool
	micHint      string
	lastFilter   string
}

func (m *mockSwitcher) SwitchToHeadset(_ context.Context, filter string) (bool, string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.switchCalls++
	m.lastFilter = filter
	return m.switched, m.micHint
}

func (m *mockSwitcher) Restore() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.restoreCalls++
	return true
}

type mockCapture struct {
	mu        sync.Mutex
	failCount int
	starts    int
	closed    bool
	onData    func(pcm []byte)
}

func (m *mockCapture) Start(strict bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.starts++
	if m.failCount > 0 {
		m.failCount--
		return errors.New("device not ready yet")
	}
	return nil
}

func (m *mockCapture) Close() {
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
}

func TestControllerLifecycleAndBTProfileRestore(t *testing.T) {
	sw := &mockSwitcher{switched: true, micHint: "Wireless Earbuds"}

	var (
		mu             sync.Mutex
		createdDevices []string
		activeCap      *mockCapture
		profileChanges atomic.Int32
		sentPCM        []byte
	)
	startedCh := make(chan struct{}, 2)

	ctx, cancel := context.WithCancel(context.Background())
	c := &Controller{
		cfg: ControllerConfig{
			PlaybackDevice: "Earbuds",
			BTAutoProfile:  true,
			SampleRate:     16000,
			Channels:       1,
			BufferMs:       20,
		},
		sendAudio: func(_ udpstream.Format, pcm []byte) error {
			mu.Lock()
			sentPCM = append(sentPCM, pcm...)
			mu.Unlock()
			return nil
		},
		onProfileChanged: func() {
			profileChanges.Add(1)
		},
		switcher: sw,
		newCapture: func(acfg audio.Config, onData func(pcm []byte)) (micCapturer, error) {
			mu.Lock()
			createdDevices = append(createdDevices, acfg.Device)
			mc := &mockCapture{onData: onData}
			activeCap = mc
			mu.Unlock()
			select {
			case startedCh <- struct{}{}:
			default:
			}
			return mc, nil
		},
		settleWait:     10 * time.Millisecond,
		retryWait:      5 * time.Millisecond,
		captureRetries: 2,
		notifyCh:       make(chan struct{}, 1),
		ctx:            ctx,
		cancel:         cancel,
		done:           make(chan struct{}),
	}
	go c.run()

	// Enable mic -> must switch BT profile, notify player reopen, and start capture using BT micHint.
	c.SetWanted(true)
	select {
	case <-startedCh:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for mic capture start")
	}

	// Simulate captured PCM block.
	mu.Lock()
	capRef := activeCap
	mu.Unlock()
	capRef.onData([]byte{1, 2, 3, 4})

	// Disable mic -> must close capture and restore A2DP profile.
	c.SetWanted(false)
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		sw.mu.Lock()
		r := sw.restoreCalls
		sw.mu.Unlock()
		if r == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	c.Close()

	sw.mu.Lock()
	if sw.switchCalls != 1 || sw.restoreCalls != 1 || sw.lastFilter != "Earbuds" {
		t.Fatalf("switcher calls = (switch=%d restore=%d filter=%q), want (1, 1, Earbuds)", sw.switchCalls, sw.restoreCalls, sw.lastFilter)
	}
	sw.mu.Unlock()

	if profileChanges.Load() != 2 {
		t.Fatalf("onProfileChanged called %d times, want 2 (switch + restore)", profileChanges.Load())
	}

	mu.Lock()
	if len(createdDevices) != 1 || createdDevices[0] != "Wireless Earbuds" {
		t.Fatalf("created capture devices = %v, want [Wireless Earbuds]", createdDevices)
	}
	if len(sentPCM) != 4 {
		t.Fatalf("sentPCM len = %d, want 4", len(sentPCM))
	}
	mu.Unlock()

	capRef.mu.Lock()
	if !capRef.closed {
		t.Fatal("expected capture device to be closed")
	}
	capRef.mu.Unlock()
}

func TestControllerCloseRestoresBTProfileEvenWhenStillWanted(t *testing.T) {
	sw := &mockSwitcher{switched: true, micHint: "Wireless Earbuds"}
	startedCh := make(chan struct{}, 1)

	ctx, cancel := context.WithCancel(context.Background())
	c := &Controller{
		cfg: ControllerConfig{
			PlaybackDevice: "Earbuds",
			BTAutoProfile:  true,
			SampleRate:     16000,
			Channels:       1,
			BufferMs:       20,
		},
		switcher: sw,
		newCapture: func(_ audio.Config, onData func(pcm []byte)) (micCapturer, error) {
			select {
			case startedCh <- struct{}{}:
			default:
			}
			return &mockCapture{onData: onData}, nil
		},
		settleWait:     5 * time.Millisecond,
		retryWait:      5 * time.Millisecond,
		captureRetries: 1,
		notifyCh:       make(chan struct{}, 1),
		ctx:            ctx,
		cancel:         cancel,
		done:           make(chan struct{}),
	}
	go c.run()

	c.SetWanted(true)
	select {
	case <-startedCh:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for capture start")
	}

	// Close directly while mic is still wanted (e.g. SIGTERM during call).
	c.Close()

	sw.mu.Lock()
	restored := sw.restoreCalls
	sw.mu.Unlock()
	if restored != 1 {
		t.Fatalf("restoreCalls on Close = %d, want 1", restored)
	}
}

func TestControllerRetriesAfterInitialCaptureFailure(t *testing.T) {
	var attempts atomic.Int32
	startedCh := make(chan struct{}, 2)

	ctx, cancel := context.WithCancel(context.Background())
	c := &Controller{
		cfg: ControllerConfig{
			SampleRate: 16000,
			Channels:   1,
			BufferMs:   20,
		},
		newCapture: func(_ audio.Config, onData func(pcm []byte)) (micCapturer, error) {
			n := attempts.Add(1)
			if n == 1 {
				return &mockCapture{failCount: 1, onData: onData}, nil
			}
			select {
			case startedCh <- struct{}{}:
			default:
			}
			return &mockCapture{onData: onData}, nil
		},
		settleWait:      5 * time.Millisecond,
		retryWait:       5 * time.Millisecond,
		failedRetryWait: 20 * time.Millisecond,
		captureRetries:  1,
		notifyCh:        make(chan struct{}, 1),
		ctx:             ctx,
		cancel:          cancel,
		done:            make(chan struct{}),
	}
	go c.run()
	defer c.Close()

	// Send wanted=true once; first attempt fails, controller must retry automatically.
	c.SetWanted(true)
	select {
	case <-startedCh:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for controller to recover after initial capture failure")
	}
	if attempts.Load() < 2 {
		t.Fatalf("attempts = %d, want >= 2", attempts.Load())
	}
}
