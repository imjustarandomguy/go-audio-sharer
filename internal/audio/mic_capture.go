package audio

import (
	"fmt"
	"log"
	"runtime"
	"sync"
	"sync/atomic"

	"github.com/gen2brain/malgo"
)

const (
	DefaultMicSampleRate    = 16000
	DefaultMicChannels      = 1
	DefaultMicBitsPerSample = 16
	DefaultMicBufferMs      = 20
)

type micBuf struct {
	data []byte
}

// MicCapture captures raw 16-bit PCM directly from a microphone input device
// (excluding loopback monitor sources unless explicitly matched) via malgo.
// Captured blocks are handed off to a background sender goroutine via a bounded
// channel so the real-time miniaudio callback never performs blocking I/O.
type MicCapture struct {
	ctx    *lockedAudioContext
	config Config
	onData func(pcm []byte)

	opMu     sync.Mutex
	mu       sync.Mutex
	device   *malgo.Device
	started  bool
	closed   bool
	stopping atomic.Bool

	bufPool sync.Pool
	sendCh  chan *micBuf
	wg      sync.WaitGroup
}

// NewMicCapture initializes an audio context for direct microphone capture.
func NewMicCapture(cfg Config, onData func(pcm []byte)) (*MicCapture, error) {
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = DefaultMicSampleRate
	}
	if cfg.Channels <= 0 {
		cfg.Channels = DefaultMicChannels
	}
	if cfg.BitsPerSample <= 0 {
		cfg.BitsPerSample = DefaultMicBitsPerSample
	}
	if cfg.BufferMs <= 0 {
		cfg.BufferMs = DefaultMicBufferMs
	}

	var backends []malgo.Backend
	if runtime.GOOS == "linux" {
		backends = recorderBackends
	}
	c, err := newLockedAudioContext(backends)
	if err != nil {
		return nil, err
	}

	return &MicCapture{
		ctx:    c,
		config: cfg,
		onData: onData,
	}, nil
}

// Config returns the normalized capture format configuration.
func (m *MicCapture) Config() Config {
	return m.config
}

// Start opens and starts capturing from the microphone. When strictFilter is
// true and Config.Device is non-empty, Start returns an error if no matching
// capture device is currently present (useful while waiting for a Bluetooth
// HFP source to appear after switching profiles).
func (m *MicCapture) Start(strictFilter bool) error {
	m.opMu.Lock()
	defer m.opMu.Unlock()

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return errAudioContextClosed
	}
	if m.started {
		m.mu.Unlock()
		return nil
	}
	devFilter := m.config.Device
	m.mu.Unlock()

	sendCh := make(chan *micBuf, 16)
	m.mu.Lock()
	m.sendCh = sendCh
	m.mu.Unlock()

	var dev *malgo.Device
	err := m.ctx.do(func(ctx malgo.Context) error {
		info, matched, err := captureDeviceMatch(ctx, devFilter)
		if err != nil {
			return err
		}
		if strictFilter && devFilter != "" && !matched {
			return fmt.Errorf("microphone device matching %q not found", devFilter)
		}
		log.Printf("Mic capture device: %s (filter=%q matched=%v)", info.Name(), devFilter, matched)

		dc := malgo.DefaultDeviceConfig(malgo.Capture)
		dc.Capture.Format = malgo.FormatS16
		dc.Capture.Channels = uint32(m.config.Channels)
		dc.SampleRate = uint32(m.config.SampleRate)
		dc.PeriodSizeInMilliseconds = uint32(m.config.BufferMs)
		dc.Alsa.NoMMap = 1
		if devFilter != "" && matched {
			dc.Capture.DeviceID = info.ID.Pointer()
		}

		d, err := malgo.InitDevice(ctx, dc, malgo.DeviceCallbacks{
			Data: func(_, in []byte, _ uint32) {
				m.handleCapture(sendCh, in)
			},
		})
		if err != nil {
			return fmt.Errorf("could not init mic capture device: %w", err)
		}
		if err := d.Start(); err != nil {
			m.stopping.Store(true)
			d.Uninit()
			m.stopping.Store(false)
			return fmt.Errorf("could not start mic capture device: %w", err)
		}
		dev = d
		return nil
	})
	if err != nil {
		m.mu.Lock()
		m.sendCh = nil
		m.mu.Unlock()
		return err
	}

	m.wg.Add(1)
	go m.sendLoop(sendCh)

	m.mu.Lock()
	m.device = dev
	m.started = true
	m.mu.Unlock()
	return nil
}

func (m *MicCapture) handleCapture(ch chan *micBuf, in []byte) {
	if len(in) == 0 || m.stopping.Load() || ch == nil {
		return
	}

	var mb *micBuf
	if v := m.bufPool.Get(); v != nil {
		mb = v.(*micBuf)
	} else {
		mb = &micBuf{}
	}
	if cap(mb.data) < len(in) {
		mb.data = make([]byte, len(in))
	} else {
		mb.data = mb.data[:len(in)]
	}
	copy(mb.data, in)

	select {
	case ch <- mb:
	default:
		// Drop frame rather than blocking the real-time miniaudio thread.
		m.bufPool.Put(mb)
	}
}

func (m *MicCapture) sendLoop(ch chan *micBuf) {
	defer m.wg.Done()
	for mb := range ch {
		if m.onData != nil && len(mb.data) > 0 {
			m.onData(mb.data)
		}
		m.bufPool.Put(mb)
	}
}

// Stop stops microphone capture and waits for pending blocks to drain.
func (m *MicCapture) Stop() {
	m.opMu.Lock()
	defer m.opMu.Unlock()
	m.stopLocked()
}

func (m *MicCapture) stopLocked() {
	m.mu.Lock()
	if !m.started {
		m.mu.Unlock()
		return
	}
	m.started = false
	dev := m.device
	m.device = nil
	m.mu.Unlock()

	if dev != nil {
		m.stopping.Store(true)
		_ = m.ctx.do(func(_ malgo.Context) error {
			_ = dev.Stop()
			dev.Uninit()
			return nil
		})
		m.stopping.Store(false)
	}

	m.mu.Lock()
	ch := m.sendCh
	m.sendCh = nil
	m.mu.Unlock()
	if ch != nil {
		close(ch)
		m.wg.Wait()
	}
}

// Close stops capture and releases the underlying audio context.
func (m *MicCapture) Close() {
	if m == nil {
		return
	}
	m.opMu.Lock()
	m.mu.Lock()
	m.closed = true
	m.mu.Unlock()
	m.stopLocked()
	if m.ctx != nil {
		m.ctx.close()
	}
	m.opMu.Unlock()
}
