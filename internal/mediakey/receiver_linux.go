//go:build linux

package mediakey

import (
	"fmt"
	"log"
	"os"
	"sync"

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
)

// Receiver exposes a lightweight MPRIS2 D-Bus media player on Linux so desktop
// environments and BlueZ AVRCP automatically route Bluetooth earbud media keys
// (Play/Pause/Next/Previous/Stop) to the audio client without root or evdev.
type Receiver struct {
	conn    *dbus.Conn
	busName string
	props   *prop.Properties

	mu     sync.Mutex
	onKey  func(key uint8)
	active bool
	closed bool
	once   sync.Once
}

type mprisRoot struct{}

func (mprisRoot) Raise() *dbus.Error { return nil }
func (mprisRoot) Quit() *dbus.Error  { return nil }

type mprisPlayer struct {
	r *Receiver
}

func (p mprisPlayer) emit(key uint8) *dbus.Error {
	p.r.mu.Lock()
	fn := p.r.onKey
	closed := p.r.closed
	p.r.mu.Unlock()
	log.Printf("MPRIS2 media key received: %s", udpstream.MediaKeyName(key))
	if !closed && fn != nil {
		fn(key)
	}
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

// SetActive toggles the advertised MPRIS2 PlaybackStatus between "Playing"
// (while streaming so AVRCP/media buttons route here) and "Stopped".
func (r *Receiver) SetActive(active bool) {
	if r == nil {
		return
	}
	r.mu.Lock()
	if r.closed || r.active == active {
		r.mu.Unlock()
		return
	}
	r.active = active
	props := r.props
	r.mu.Unlock()

	if props != nil {
		status := "Stopped"
		if active {
			status = "Playing"
		}
		props.SetMust(mprisPlayerIface, "PlaybackStatus", status)
	}
}

// Close unregisters the MPRIS2 D-Bus service and closes its session connection.
func (r *Receiver) Close() {
	if r == nil {
		return
	}
	r.once.Do(func() {
		r.mu.Lock()
		r.closed = true
		r.onKey = nil
		props := r.props
		conn := r.conn
		busName := r.busName
		r.mu.Unlock()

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
