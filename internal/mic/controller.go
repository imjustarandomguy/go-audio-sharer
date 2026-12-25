package mic

import (
	"context"
	"log"
	"sync"
	"time"

	"go-audio-sharer/internal/audio"
	"go-audio-sharer/internal/udpstream"
)

const (
	defaultBTProfileSettleWait = 600 * time.Millisecond
	defaultCaptureRetryWait    = 300 * time.Millisecond
	defaultCaptureRetries      = 6
	defaultFailedRetryWait     = 2 * time.Second
)

type profileSwitcher interface {
	SwitchToHeadset(ctx context.Context, playbackDeviceFilter string) (switched bool, micHint string)
	Restore() bool
}

type micCapturer interface {
	Start(strictFilter bool) error
	Close()
}

// ControllerConfig configures client-side on-demand reverse microphone capture.
type ControllerConfig struct {
	PlaybackDevice       string        // playback device substring filter (used to locate matching BT card)
	ActivePlaybackDevice func() string // optional callback returning the actual opened playback device name
	MicDevice            string        // optional explicit mic capture device substring
	BTAutoProfile        bool          // automatically switch matching BT card A2DP <-> HFP on Linux
	SampleRate           int           // 0 -> DefaultMicSampleRate (16000 Hz)
	Channels             int           // 0 -> DefaultMicChannels (1)
	BufferMs             int           // 0 -> DefaultMicBufferMs (20 ms)
}

// Controller coordinates on-demand microphone capture and optional Bluetooth
// headset profile switching on the client in response to server TypeMicCtrl
// messages. SetWanted is completely non-blocking so it never stalls the UDP
// audio receive loop.
type Controller struct {
	cfg              ControllerConfig
	sendAudio        func(f udpstream.Format, pcm []byte) error
	onProfileChanged func()

	switcher        profileSwitcher
	newCapture      func(cfg audio.Config, onData func(pcm []byte)) (micCapturer, error)
	settleWait      time.Duration
	retryWait       time.Duration
	failedRetryWait time.Duration
	captureRetries  int

	mu       sync.Mutex
	wanted   bool
	notifyCh chan struct{}

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once
}

// NewController creates and starts the background controller loop for one UDP
// client session. Always call Close() when the session ends to stop capture and
// restore any switched Bluetooth profile.
func NewController(
	cfg ControllerConfig,
	sendAudio func(f udpstream.Format, pcm []byte) error,
	onProfileChanged func(),
) *Controller {
	if cfg.SampleRate <= 0 {
		cfg.SampleRate = audio.DefaultMicSampleRate
	}
	if cfg.Channels <= 0 {
		cfg.Channels = audio.DefaultMicChannels
	}
	if cfg.BufferMs <= 0 {
		cfg.BufferMs = audio.DefaultMicBufferMs
	}

	ctx, cancel := context.WithCancel(context.Background())
	c := &Controller{
		cfg:              cfg,
		sendAudio:        sendAudio,
		onProfileChanged: onProfileChanged,
		switcher:         newProfileSwitcher(),
		newCapture: func(acfg audio.Config, onData func(pcm []byte)) (micCapturer, error) {
			return audio.NewMicCapture(acfg, onData)
		},
		settleWait:      defaultBTProfileSettleWait,
		retryWait:       defaultCaptureRetryWait,
		failedRetryWait: defaultFailedRetryWait,
		captureRetries:  defaultCaptureRetries,
		notifyCh:       make(chan struct{}, 1),
		ctx:            ctx,
		cancel:         cancel,
		done:           make(chan struct{}),
	}
	go c.run()
	return c
}

// SetWanted updates whether reverse mic capture should be active. Non-blocking.
func (c *Controller) SetWanted(wanted bool) {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.wanted = wanted
	c.mu.Unlock()
	select {
	case c.notifyCh <- struct{}{}:
	default:
	}
}

func (c *Controller) isWanted() bool {
	c.mu.Lock()
	w := c.wanted
	c.mu.Unlock()
	return w
}

func (c *Controller) waitInterruptible(d time.Duration, expectWanted bool) bool {
	if d <= 0 {
		return c.ctx.Err() == nil && c.isWanted() == expectWanted
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	for {
		select {
		case <-c.ctx.Done():
			return false
		case <-c.notifyCh:
			if c.isWanted() != expectWanted {
				return false
			}
		case <-timer.C:
			return c.ctx.Err() == nil && c.isWanted() == expectWanted
		}
	}
}

func (c *Controller) run() {
	defer close(c.done)

	var (
		activeCapture micCapturer
		btSwitched    bool
	)

	stopMic := func() {
		if activeCapture != nil {
			activeCapture.Close()
			activeCapture = nil
			log.Printf("Stopped reverse microphone streaming")
		}
		if btSwitched {
			btSwitched = false
			if c.switcher != nil && c.switcher.Restore() {
				if c.onProfileChanged != nil {
					c.onProfileChanged()
				}
			}
		}
	}

	defer stopMic()

	for {
		want := c.isWanted()
		startFailed := false
		if want && activeCapture == nil {
			var micHint string
			if c.cfg.BTAutoProfile && c.switcher != nil {
				playbackFilter := c.cfg.PlaybackDevice
				if c.cfg.ActivePlaybackDevice != nil {
					if actual := c.cfg.ActivePlaybackDevice(); actual != "" {
						playbackFilter = actual
					}
				}
				var switched bool
				switched, micHint = c.switcher.SwitchToHeadset(c.ctx, playbackFilter)
				if switched {
					btSwitched = true
					if c.onProfileChanged != nil {
						c.onProfileChanged()
					}
					if !c.waitInterruptible(c.settleWait, true) {
						stopMic()
						if c.ctx.Err() != nil {
							return
						}
						continue
					}
				}
			}

			devFilter := c.cfg.MicDevice
			if devFilter == "" {
				devFilter = micHint
			}

			micFmt := udpstream.Format{
				SampleRate:    c.cfg.SampleRate,
				Channels:      c.cfg.Channels,
				BitsPerSample: audio.DefaultMicBitsPerSample,
			}
			capCfg := audio.Config{
				SampleRate:    micFmt.SampleRate,
				Channels:      micFmt.Channels,
				BitsPerSample: micFmt.BitsPerSample,
				BufferMs:      c.cfg.BufferMs,
				Device:        devFilter,
			}

			capDev, err := c.startCaptureWithRetry(capCfg, micFmt)
			if err != nil {
				log.Printf("Reverse mic capture failed: %v", err)
				// Restore BT profile if we switched it and capture couldn't start.
				stopMic()
				startFailed = true
			} else {
				activeCapture = capDev
				log.Printf("Started reverse microphone streaming (%d Hz, %d ch)", micFmt.SampleRate, micFmt.Channels)
			}
		} else if !want && (activeCapture != nil || btSwitched) {
			stopMic()
		}

		// Re-check before sleeping in case wanted flipped while reconciling.
		if c.isWanted() != (activeCapture != nil) && c.ctx.Err() == nil {
			if c.isWanted() && activeCapture == nil && startFailed {
				// Retry periodically while still wanted (e.g., slow BT HFP activation)
				// rather than staying permanently idle.
				wait := c.failedRetryWait
				if wait <= 0 {
					wait = defaultFailedRetryWait
				}
				timer := time.NewTimer(wait)
				select {
				case <-c.ctx.Done():
					timer.Stop()
					return
				case <-c.notifyCh:
					timer.Stop()
				case <-timer.C:
				}
				continue
			}
			continue
		}

		select {
		case <-c.ctx.Done():
			return
		case <-c.notifyCh:
		}
	}
}

func (c *Controller) startCaptureWithRetry(capCfg audio.Config, micFmt udpstream.Format) (micCapturer, error) {
	onPCM := func(pcm []byte) {
		if c.sendAudio != nil {
			_ = c.sendAudio(micFmt, pcm)
		}
	}

	attempts := 1
	if capCfg.Device != "" && c.captureRetries > 1 {
		attempts = c.captureRetries
	}

	var lastErr error
	for i := 0; i < attempts; i++ {
		if c.ctx.Err() != nil || !c.isWanted() {
			return nil, context.Canceled
		}
		capDev, err := c.newCapture(capCfg, onPCM)
		if err != nil {
			lastErr = err
		} else {
			// Use strict device matching on initial retries so a newly appearing
			// Bluetooth HFP source is picked; fall back to default on final attempt.
			strict := capCfg.Device != "" && i < attempts-1
			if err := capDev.Start(strict); err == nil {
				return capDev, nil
			} else {
				capDev.Close()
				lastErr = err
			}
		}
		if i < attempts-1 {
			if !c.waitInterruptible(c.retryWait, true) {
				return nil, context.Canceled
			}
		}
	}
	return nil, lastErr
}

// Close stops microphone capture, restores any switched Bluetooth profile, and
// waits for the controller goroutine to exit.
func (c *Controller) Close() {
	if c == nil {
		return
	}
	c.once.Do(func() {
		c.cancel()
		<-c.done
	})
}
