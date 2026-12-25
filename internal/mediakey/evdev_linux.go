//go:build linux

package mediakey

import (
	"errors"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"

	"go-audio-sharer/internal/udpstream"
)

const (
	// EVIOCGRAB = _IOW('E', 0x90, int)
	eviocGrab = 0x40044590

	evKey = 0x01

	keyPause        = 119
	keyNextSong     = 163
	keyPlayPause    = 164
	keyPreviousSong = 165
	keyStopCD       = 166
	keyPlayCD       = 200
	keyPauseCD      = 201
	keyPlay         = 207

	evdevRescanMs    = 2000
	evdevMaxRescanMs = 15000
)

// inputEvent matches the Linux kernel struct input_event layout.
type inputEvent struct {
	Time  syscall.Timeval
	Type  uint16
	Code  uint16
	Value int32
}

type avrcpDevice struct {
	devPath string
	name    string
}

func isAVRCPName(name string) bool {
	return strings.HasSuffix(strings.ToLower(strings.TrimSpace(name)), "(avrcp)")
}

func stripAVRCPSuffix(name string) string {
	trimmed := strings.TrimSpace(name)
	lower := strings.ToLower(trimmed)
	if strings.HasSuffix(lower, "(avrcp)") {
		trimmed = strings.TrimSpace(trimmed[:len(trimmed)-len("(avrcp)")])
	}
	return trimmed
}

func matchesDeviceHint(avrcpName, hint string) bool {
	if !isAVRCPName(avrcpName) {
		return false
	}
	h := strings.ToLower(strings.TrimSpace(hint))
	if h == "" {
		return true
	}
	base := strings.ToLower(stripAVRCPSuffix(avrcpName))
	if base == "" {
		return false
	}
	return strings.Contains(h, base) || strings.Contains(base, h)
}

func mapEvdevKey(code uint16) (uint8, bool) {
	switch code {
	case keyPlayPause, keyPlayCD, keyPauseCD, keyPlay, keyPause:
		return udpstream.MediaKeyPlayPause, true
	case keyNextSong:
		return udpstream.MediaKeyNext, true
	case keyPreviousSong:
		return udpstream.MediaKeyPrevious, true
	case keyStopCD:
		return udpstream.MediaKeyStop, true
	default:
		return 0, false
	}
}

func findAVRCPDevice(sysInputRoot, hint string) (avrcpDevice, bool) {
	entries, err := filepath.Glob(filepath.Join(sysInputRoot, "event*"))
	if err != nil {
		return avrcpDevice{}, false
	}
	sort.Strings(entries)

	for _, entry := range entries {
		nameBytes, err := os.ReadFile(filepath.Join(entry, "device", "name"))
		if err != nil {
			continue
		}
		name := strings.TrimSpace(string(nameBytes))
		if !matchesDeviceHint(name, hint) {
			continue
		}
		return avrcpDevice{
			devPath: filepath.Join("/dev/input", filepath.Base(entry)),
			name:    name,
		}, true
	}
	return avrcpDevice{}, false
}

// avrcpGrabber exclusively grabs a matching Bluetooth AVRCP evdev device
// (EVIOCGRAB) while remote audio streaming is active so earbud buttons bypass
// local media players (mpv, browser tabs, etc.) and release cleanly on stop.
type avrcpGrabber struct {
	mu     sync.Mutex
	stopR  int
	stopW  int
	done   chan struct{}
	active bool
	onKey  func(key uint8)
}

func newAVRCPGrabber(onKey func(key uint8)) *avrcpGrabber {
	return &avrcpGrabber{
		stopR: -1,
		stopW: -1,
		onKey: onKey,
	}
}

func (g *avrcpGrabber) Start(hint string) {
	g.mu.Lock()
	if g.active {
		g.mu.Unlock()
		return
	}
	var pipeFds [2]int
	if err := unix.Pipe2(pipeFds[:], unix.O_NONBLOCK|unix.O_CLOEXEC); err != nil {
		g.mu.Unlock()
		log.Printf("AVRCP evdev grab disabled (pipe2 failed: %v)", err)
		return
	}
	g.stopR = pipeFds[0]
	g.stopW = pipeFds[1]
	g.done = make(chan struct{})
	g.active = true
	stopR := g.stopR
	done := g.done
	g.mu.Unlock()

	go g.run(hint, stopR, done)
}

func (g *avrcpGrabber) Stop() {
	g.mu.Lock()
	if !g.active {
		g.mu.Unlock()
		return
	}
	g.active = false
	stopR := g.stopR
	stopW := g.stopW
	done := g.done
	g.stopR = -1
	g.stopW = -1
	g.done = nil
	g.mu.Unlock()

	if stopW >= 0 {
		_, _ = unix.Write(stopW, []byte{1})
	}
	if done != nil {
		<-done
	}
	if stopR >= 0 {
		_ = unix.Close(stopR)
	}
	if stopW >= 0 {
		_ = unix.Close(stopW)
	}
}

func (g *avrcpGrabber) run(hint string, stopR int, done chan struct{}) {
	defer close(done)

	loggedErr := make(map[string]bool)
	rescanMs := evdevRescanMs

	for {
		if isPipeSignaled(stopR) {
			return
		}

		dev, ok := findAVRCPDevice("/sys/class/input", hint)
		if !ok {
			if waitStop(stopR, rescanMs) {
				return
			}
			rescanMs = min(rescanMs*2, evdevMaxRescanMs)
			continue
		}
		rescanMs = evdevRescanMs

		fd, err := unix.Open(dev.devPath, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		if err != nil {
			key := dev.devPath + ":" + err.Error()
			if !loggedErr[key] {
				loggedErr[key] = true
				log.Printf("AVRCP evdev grab unavailable for %s (%s): %v (using MPRIS2 fallback)", dev.devPath, dev.name, err)
			}
			if waitStop(stopR, evdevRescanMs) {
				return
			}
			continue
		}

		if err := unix.IoctlSetInt(fd, eviocGrab, 1); err != nil {
			_ = unix.Close(fd)
			key := dev.devPath + ":grab:" + err.Error()
			if !loggedErr[key] {
				loggedErr[key] = true
				log.Printf("AVRCP evdev EVIOCGRAB failed for %s (%s): %v (using MPRIS2 fallback)", dev.devPath, dev.name, err)
			}
			if waitStop(stopR, evdevRescanMs) {
				return
			}
			continue
		}

		// Clear prior error cache once we successfully grab.
		clear(loggedErr)
		log.Printf("AVRCP evdev grab active: %s (%s)", dev.devPath, dev.name)

		stopped := g.readLoop(fd, stopR, dev)

		_ = unix.IoctlSetInt(fd, eviocGrab, 0)
		_ = unix.Close(fd)
		log.Printf("AVRCP evdev grab released: %s (%s)", dev.devPath, dev.name)

		if stopped {
			return
		}
		if waitStop(stopR, evdevRescanMs) {
			return
		}
	}
}

func (g *avrcpGrabber) readLoop(fd, stopR int, dev avrcpDevice) (stopped bool) {
	var ev inputEvent
	evBytes := unsafe.Slice((*byte)(unsafe.Pointer(&ev)), unsafe.Sizeof(ev))

	fds := []unix.PollFd{
		{Fd: int32(fd), Events: unix.POLLIN},
		{Fd: int32(stopR), Events: unix.POLLIN},
	}

	for {
		fds[0].Revents = 0
		fds[1].Revents = 0

		n, err := unix.Poll(fds, -1)
		if err != nil {
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			return false
		}
		if n <= 0 {
			continue
		}
		if fds[1].Revents&(unix.POLLIN|unix.POLLHUP|unix.POLLERR) != 0 {
			return true
		}
		if fds[0].Revents&(unix.POLLHUP|unix.POLLERR|unix.POLLNVAL) != 0 {
			log.Printf("AVRCP evdev device disconnected: %s (%s)", dev.devPath, dev.name)
			return false
		}
		if fds[0].Revents&unix.POLLIN == 0 {
			continue
		}

		for {
			r, err := unix.Read(fd, evBytes)
			if err != nil {
				if errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EWOULDBLOCK) {
					break
				}
				if errors.Is(err, syscall.EINTR) {
					continue
				}
				log.Printf("AVRCP evdev read ended on %s (%s): %v", dev.devPath, dev.name, err)
				return false
			}
			if r == 0 {
				return false
			}
			if r != len(evBytes) {
				continue
			}
			if ev.Type == evKey && ev.Value == 1 {
				if key, ok := mapEvdevKey(ev.Code); ok && g.onKey != nil {
					g.onKey(key)
				}
			}
		}
	}
}

func isPipeSignaled(fd int) bool {
	fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}}
	n, err := unix.Poll(fds, 0)
	return err == nil && n > 0 && fds[0].Revents&(unix.POLLIN|unix.POLLHUP|unix.POLLERR) != 0
}

func waitStop(stopR int, timeoutMs int) bool {
	fds := []unix.PollFd{{Fd: int32(stopR), Events: unix.POLLIN}}
	for {
		n, err := unix.Poll(fds, timeoutMs)
		if err != nil {
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			return true
		}
		return n > 0 && fds[0].Revents&(unix.POLLIN|unix.POLLHUP|unix.POLLERR) != 0
	}
}
