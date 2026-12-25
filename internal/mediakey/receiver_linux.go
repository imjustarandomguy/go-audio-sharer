//go:build linux

package mediakey

import (
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"github.com/godbus/dbus/v5"
	"github.com/godbus/dbus/v5/introspect"
	"github.com/godbus/dbus/v5/prop"

	"go-audio-sharer/internal/udpstream"
)

const (
	mprisObjectPath  = dbus.ObjectPath("/org/mpris/MediaPlayer2")
	mprisRootIface   = "org.mpris.MediaPlayer2"
	mprisPlayerIface = "org.mpris.MediaPlayer2.Player"
	mprisBaseBusName = "org.mpris.MediaPlayer2.audio_sharer_client"
	mprisTrackID     = dbus.ObjectPath("/org/mpris/MediaPlayer2/AudioSharer/Track/1")
	crossSourceDedup = 150 * time.Millisecond
)

// Receiver exposes a lightweight MPRIS2 D-Bus media player on Linux and, when
// permitted, exclusively grabs the Bluetooth headset's AVRCP evdev input device
// while streaming so earbud media buttons take priority over local players.
type Receiver struct {
	conn    *dbus.Conn
	busName string
	props   *prop.Properties
	grabber *avrcpGrabber

	opMu       sync.Mutex
	mu         sync.Mutex
	onKey      func(key uint8)
	deviceHint string
	active     bool
	closed     bool
	lastKey    uint8
	lastSource string
	lastEmit   time.Time
	once       sync.Once
}

type mprisRoot struct{}

func (mprisRoot) Raise() *dbus.Error { return nil }
func (mprisRoot) Quit() *dbus.Error  { return nil }

type mprisPlayer struct {
	r *Receiver
}

func (r *Receiver) emitFrom(source string, key uint8) {
	now := time.Now()
	r.mu.Lock()
	fn := r.onKey
	closed := r.closed
	dup := !closed && r.lastKey == key && r.lastSource != "" && r.lastSource != source && now.Sub(r.lastEmit) < crossSourceDedup
	if !dup {
		r.lastKey = key
		r.lastSource = source
		r.lastEmit = now
	}
	r.mu.Unlock()
	if dup {
		return
	}
	log.Printf("%s media key received: %s", source, udpstream.MediaKeyName(key))
	if !closed && fn != nil {
		fn(key)
	}
}

func (p mprisPlayer) emit(key uint8) *dbus.Error {
	p.r.emitFrom("MPRIS2", key)
	return nil
}

func (p mprisPlayer) Play() *dbus.Error      { return p.emit(udpstream.MediaKeyPlayPause) }
func (p mprisPlayer) Pause() *dbus.Error     { return p.emit(udpstream.MediaKeyPlayPause) }
func (p mprisPlayer) PlayPause() *dbus.Error { return p.emit(udpstream.MediaKeyPlayPause) }
func (p mprisPlayer) Next() *dbus.Error      { return p.emit(udpstream.MediaKeyNext) }
func (p mprisPlayer) Previous() *dbus.Error  { return p.emit(udpstream.MediaKeyPrevious) }
func (p mprisPlayer) Stop() *dbus.Error      { return p.emit(udpstream.MediaKeyStop) }
func (p mprisPlayer) SetPosition(_ dbus.ObjectPath, _ int64) *dbus.Error {
	return nil
}
func (p mprisPlayer) OpenUri(_ string) *dbus.Error {
	return nil
}

// NewReceiver connects to the session D-Bus and exports the MPRIS2 player.
func NewReceiver(onKey func(key uint8)) (*Receiver, error) {
	conn, err := dbus.ConnectSessionBus()
	if err != nil {
		return nil, fmt.Errorf("connect session D-Bus for MPRIS2: %w", err)
	}

	r := &Receiver{
		conn:  conn,
		onKey: onKey,
	}
	r.grabber = newAVRCPGrabber(func(key uint8) {
		r.emitFrom("AVRCP evdev", key)
	})

	rootObj := mprisRoot{}
	playerObj := mprisPlayer{r: r}

	if err := conn.Export(rootObj, mprisObjectPath, mprisRootIface); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("export %s: %w", mprisRootIface, err)
	}
	playerMethods := map[string]any{
		"Play":        playerObj.Play,
		"Pause":       playerObj.Pause,
		"PlayPause":   playerObj.PlayPause,
		"Next":        playerObj.Next,
		"Previous":    playerObj.Previous,
		"Stop":        playerObj.Stop,
		"Seek":        func(_ int64) *dbus.Error { return nil },
		"SetPosition": playerObj.SetPosition,
		"OpenUri":     playerObj.OpenUri,
	}
	if err := conn.ExportMethodTable(playerMethods, mprisObjectPath, mprisPlayerIface); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("export %s: %w", mprisPlayerIface, err)
	}

	propsSpec := prop.Map{
		mprisRootIface: {
			"CanQuit":             {Value: false, Writable: false, Emit: prop.EmitTrue},
			"CanRaise":            {Value: false, Writable: false, Emit: prop.EmitTrue},
			"HasTrackList":        {Value: false, Writable: false, Emit: prop.EmitTrue},
			"Identity":            {Value: "Audio Sharer", Writable: false, Emit: prop.EmitTrue},
			"DesktopEntry":        {Value: "audio-sharer", Writable: false, Emit: prop.EmitTrue},
			"SupportedUriSchemes": {Value: []string{}, Writable: false, Emit: prop.EmitTrue},
			"SupportedMimeTypes":  {Value: []string{}, Writable: false, Emit: prop.EmitTrue},
		},
		mprisPlayerIface: {
			"PlaybackStatus": {Value: "Stopped", Writable: false, Emit: prop.EmitTrue},
			"Rate":           {Value: float64(1.0), Writable: false, Emit: prop.EmitTrue},
			"MinimumRate":    {Value: float64(1.0), Writable: false, Emit: prop.EmitTrue},
			"MaximumRate":    {Value: float64(1.0), Writable: false, Emit: prop.EmitTrue},
			"Volume":         {Value: float64(1.0), Writable: true, Emit: prop.EmitTrue},
			"Position":       {Value: int64(0), Writable: false, Emit: prop.EmitFalse},
			"Metadata": {
				Value: map[string]dbus.Variant{
					"mpris:trackid": dbus.MakeVariant(mprisTrackID),
					"xesam:title":   dbus.MakeVariant("Remote Audio Stream"),
					"xesam:artist":  dbus.MakeVariant([]string{"Audio Sharer"}),
				},
				Writable: false,
				Emit:     prop.EmitTrue,
			},
			"CanGoNext":     {Value: true, Writable: false, Emit: prop.EmitTrue},
			"CanGoPrevious": {Value: true, Writable: false, Emit: prop.EmitTrue},
			"CanPlay":       {Value: true, Writable: false, Emit: prop.EmitTrue},
			"CanPause":      {Value: true, Writable: false, Emit: prop.EmitTrue},
			"CanSeek":       {Value: false, Writable: false, Emit: prop.EmitTrue},
			"CanControl":    {Value: true, Writable: false, Emit: prop.EmitTrue},
		},
	}

	props, err := prop.Export(conn, mprisObjectPath, propsSpec)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("export MPRIS2 properties: %w", err)
	}
	r.props = props

	node := &introspect.Node{
		Name: string(mprisObjectPath),
		Interfaces: []introspect.Interface{
			introspect.IntrospectData,
			prop.IntrospectData,
			{
				Name:       mprisRootIface,
				Methods:    introspect.Methods(rootObj),
				Properties: props.Introspection(mprisRootIface),
			},
			{
				Name: mprisPlayerIface,
				Methods: append(introspect.Methods(playerObj), introspect.Method{
					Name: "Seek",
					Args: []introspect.Arg{{Name: "Offset", Type: "x", Direction: "in"}},
				}),
				Properties: props.Introspection(mprisPlayerIface),
			},
		},
	}
	if err := conn.Export(introspect.NewIntrospectable(node), mprisObjectPath, "org.freedesktop.DBus.Introspectable"); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("export MPRIS2 introspection: %w", err)
	}

	busName := mprisBaseBusName
	reply, err := conn.RequestName(busName, dbus.NameFlagDoNotQueue)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("request D-Bus name %s: %w", busName, err)
	}
	if reply != dbus.RequestNameReplyPrimaryOwner {
		busName = fmt.Sprintf("%s.instance%d", mprisBaseBusName, os.Getpid())
		reply, err = conn.RequestName(busName, dbus.NameFlagDoNotQueue)
		if err != nil || reply != dbus.RequestNameReplyPrimaryOwner {
			_ = conn.Close()
			return nil, fmt.Errorf("request D-Bus fallback name %s: reply=%v err=%v", busName, reply, err)
		}
	}
	r.busName = busName
	log.Printf("MPRIS2 media key receiver registered as %s", busName)
	return r, nil
}

// SetHandler updates the callback invoked when a media key arrives.
func (r *Receiver) SetHandler(onKey func(key uint8)) {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.onKey = onKey
	r.mu.Unlock()
}

// SetDeviceHint records the active playback device name so the AVRCP evdev
// grabber matches only the corresponding Bluetooth headset/earbuds. If already
// active and the hint changed, the grabber is restarted against the new hint.
func (r *Receiver) SetDeviceHint(name string) {
	if r == nil {
		return
	}
	r.opMu.Lock()
	defer r.opMu.Unlock()

	r.mu.Lock()
	if r.closed || r.deviceHint == name {
		r.mu.Unlock()
		return
	}
	r.deviceHint = name
	active := r.active
	grabber := r.grabber
	r.mu.Unlock()

	if active && grabber != nil {
		grabber.Stop()
		grabber.Start(name)
	}
}

// SetActive toggles the advertised MPRIS2 PlaybackStatus between "Playing"
// (while streaming so AVRCP/media buttons route here) and "Stopped", and
// starts/stops the exclusive AVRCP evdev grab.
func (r *Receiver) SetActive(active bool) {
	if r == nil {
		return
	}
	r.opMu.Lock()
	defer r.opMu.Unlock()

	r.mu.Lock()
	if r.closed || r.active == active {
		r.mu.Unlock()
		return
	}
	r.active = active
	props := r.props
	grabber := r.grabber
	hint := r.deviceHint
	r.mu.Unlock()

	if grabber != nil {
		if active {
			grabber.Start(hint)
		} else {
			grabber.Stop()
		}
	}

	if props != nil {
		status := "Stopped"
		if active {
			status = "Playing"
		}
		props.SetMust(mprisPlayerIface, "PlaybackStatus", status)
	}
}

// Close unregisters the MPRIS2 D-Bus service, releases any AVRCP evdev grab,
// and closes the session connection.
func (r *Receiver) Close() {
	if r == nil {
		return
	}
	r.once.Do(func() {
		r.opMu.Lock()
		defer r.opMu.Unlock()

		r.mu.Lock()
		r.closed = true
		r.active = false
		r.onKey = nil
		props := r.props
		grabber := r.grabber
		conn := r.conn
		busName := r.busName
		r.mu.Unlock()

		if grabber != nil {
			grabber.Stop()
		}
		if props != nil {
			props.SetMust(mprisPlayerIface, "PlaybackStatus", "Stopped")
		}
		if conn != nil {
			if busName != "" {
				_, _ = conn.ReleaseName(busName)
			}
			_ = conn.Close()
		}
	})
}
