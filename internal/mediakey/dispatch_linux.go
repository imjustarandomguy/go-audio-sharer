//go:build linux

package mediakey

import (
	"context"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/godbus/dbus/v5"

	"go-audio-sharer/internal/udpstream"
)

const (
	mprisPrefix      = "org.mpris.MediaPlayer2."
	selfMprisPrefix  = "org.mpris.MediaPlayer2.audio_sharer"
	dbusProbeTimeout = 500 * time.Millisecond
	dbusCallTimeout  = 1 * time.Second
)

type playerCandidate struct {
	name       string
	status     string
	canControl bool
}

// Dispatcher forwards incoming remote media key commands to active local
// MPRIS2 media players over the Linux session D-Bus.
type Dispatcher struct {
	mu         sync.Mutex
	conn       *dbus.Conn
	lastPlayer string
	closed     bool
}

// NewDispatcher creates a lazy-connecting MPRIS2 media key dispatcher.
func NewDispatcher() *Dispatcher {
	return &Dispatcher{}
}

func methodForKey(key uint8) (string, bool) {
	switch key {
	case udpstream.MediaKeyPlayPause:
		return "PlayPause", true
	case udpstream.MediaKeyNext:
		return "Next", true
	case udpstream.MediaKeyPrevious:
		return "Previous", true
	case udpstream.MediaKeyStop:
		return "Stop", true
	default:
		return "", false
	}
}

// filterMprisNames returns sorted external MPRIS2 player bus names, excluding
// our own audio_sharer MPRIS exports.
func filterMprisNames(names []string) []string {
	var out []string
	for _, n := range names {
		if !strings.HasPrefix(n, mprisPrefix) {
			continue
		}
		if strings.HasPrefix(n, selfMprisPrefix) {
			continue
		}
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// selectPlayer picks the best target MPRIS2 player:
//  1. First controllable player currently "Playing"
//  2. The most recently dispatched player (if still controllable, so Pause -> Play resumes it)
//  3. First controllable player currently "Paused"
//  4. First controllable player in any other state
func selectPlayer(candidates []playerCandidate, lastPlayer string) (string, bool) {
	for _, c := range candidates {
		if c.canControl && c.status == "Playing" {
			return c.name, true
		}
	}
	if lastPlayer != "" {
		for _, c := range candidates {
			if c.canControl && c.name == lastPlayer {
				return c.name, true
			}
		}
	}
	for _, c := range candidates {
		if c.canControl && c.status == "Paused" {
			return c.name, true
		}
	}
	for _, c := range candidates {
		if c.canControl {
			return c.name, true
		}
	}
	return "", false
}

func (d *Dispatcher) getConn() (*dbus.Conn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, fmt.Errorf("dispatcher closed")
	}
	if d.conn != nil {
		return d.conn, nil
	}
	conn, err := dbus.ConnectSessionBus()
	if err != nil {
		return nil, err
	}
	d.conn = conn
	return conn, nil
}

func (d *Dispatcher) resetConn(bad *dbus.Conn) {
	d.mu.Lock()
	if d.conn == bad && bad != nil {
		d.conn = nil
		_ = bad.Close()
	}
	d.mu.Unlock()
}

// Dispatch invokes the MPRIS2 Player method corresponding to key on the best
// active local media player.
func (d *Dispatcher) Dispatch(key uint8) error {
	method, ok := methodForKey(key)
	if !ok {
		return fmt.Errorf("unknown media key: %d", key)
	}
	conn, err := d.getConn()
	if err != nil {
		return fmt.Errorf("connect session D-Bus: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), dbusProbeTimeout)
	var names []string
	err = conn.BusObject().CallWithContext(ctx, "org.freedesktop.DBus.ListNames", 0).Store(&names)
	cancel()
	if err != nil {
		d.resetConn(conn)
		return fmt.Errorf("list D-Bus names: %w", err)
	}

	players := filterMprisNames(names)
	if len(players) == 0 {
		log.Printf("Media key %s: no active MPRIS2 players found", method)
		return nil
	}

	candidates := make([]playerCandidate, 0, len(players))
	for _, name := range players {
		obj := conn.Object(name, mprisObjectPath)

		canControl := true
		pCtx, pCancel := context.WithTimeout(context.Background(), dbusProbeTimeout)
		var vCtrl dbus.Variant
		if err := obj.CallWithContext(pCtx, "org.freedesktop.DBus.Properties.Get", 0, mprisPlayerIface, "CanControl").Store(&vCtrl); err == nil {
			if b, ok := vCtrl.Value().(bool); ok {
				canControl = b
			}
		}
		pCancel()

		var status string
		sCtx, sCancel := context.WithTimeout(context.Background(), dbusProbeTimeout)
		var vStat dbus.Variant
		if err := obj.CallWithContext(sCtx, "org.freedesktop.DBus.Properties.Get", 0, mprisPlayerIface, "PlaybackStatus").Store(&vStat); err == nil {
			if s, ok := vStat.Value().(string); ok {
				status = s
			}
		}
		sCancel()

		candidates = append(candidates, playerCandidate{
			name:       name,
			status:     status,
			canControl: canControl,
		})
	}

	d.mu.Lock()
	last := d.lastPlayer
	d.mu.Unlock()

	target, found := selectPlayer(candidates, last)
	if !found {
		log.Printf("Media key %s: no controllable MPRIS2 players found", method)
		return nil
	}

	cCtx, cCancel := context.WithTimeout(context.Background(), dbusCallTimeout)
	err = conn.Object(target, mprisObjectPath).CallWithContext(cCtx, mprisPlayerIface+"."+method, 0).Err
	cCancel()
	if err != nil {
		return fmt.Errorf("invoke %s on %s: %w", method, target, err)
	}

	d.mu.Lock()
	d.lastPlayer = target
	d.mu.Unlock()
	log.Printf("Dispatched media key %s -> %s", method, target)
	return nil
}

// Close closes the underlying session D-Bus connection.
func (d *Dispatcher) Close() {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.closed = true
	conn := d.conn
	d.conn = nil
	d.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}
