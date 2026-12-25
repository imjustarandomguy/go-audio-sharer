//go:build linux

package mediakey

import (
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"go-audio-sharer/internal/udpstream"
)

func TestMethodForKey(t *testing.T) {
	tests := []struct {
		key  uint8
		want string
		ok   bool
	}{
		{udpstream.MediaKeyPlayPause, "PlayPause", true},
		{udpstream.MediaKeyNext, "Next", true},
		{udpstream.MediaKeyPrevious, "Previous", true},
		{udpstream.MediaKeyStop, "Stop", true},
		{0, "", false},
		{99, "", false},
	}
	for _, tc := range tests {
		got, ok := methodForKey(tc.key)
		if got != tc.want || ok != tc.ok {
			t.Errorf("methodForKey(%d) = (%q, %v), want (%q, %v)", tc.key, got, ok, tc.want, tc.ok)
		}
	}
}

func TestFilterMprisNames(t *testing.T) {
	in := []string{
		"org.freedesktop.DBus",
		"org.mpris.MediaPlayer2.spotify",
		"org.mpris.MediaPlayer2.audio_sharer_client",
		"org.mpris.MediaPlayer2.audio_sharer_client.instance123",
		"org.mpris.MediaPlayer2.chromium.instance42",
		":1.42",
	}
	got := filterMprisNames(in)
	want := []string{
		"org.mpris.MediaPlayer2.chromium.instance42",
		"org.mpris.MediaPlayer2.spotify",
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("filterMprisNames = %v, want %v", got, want)
	}
}

func TestSelectPlayerPriority(t *testing.T) {
	// Prefer Playing over Paused and lastPlayer.
	cands := []playerCandidate{
		{name: "org.mpris.MediaPlayer2.chromium", status: "Paused", canControl: true},
		{name: "org.mpris.MediaPlayer2.mpv", status: "Playing", canControl: false},
		{name: "org.mpris.MediaPlayer2.spotify", status: "Playing", canControl: true},
	}
	if got, ok := selectPlayer(cands, "org.mpris.MediaPlayer2.chromium"); !ok || got != "org.mpris.MediaPlayer2.spotify" {
		t.Fatalf("selectPlayer(playing) = (%q, %v), want spotify", got, ok)
	}

	// When none Playing, prefer lastPlayer so Pause -> Play resumes the same player.
	candsPaused := []playerCandidate{
		{name: "org.mpris.MediaPlayer2.chromium", status: "Paused", canControl: true},
		{name: "org.mpris.MediaPlayer2.spotify", status: "Paused", canControl: true},
	}
	if got, ok := selectPlayer(candsPaused, "org.mpris.MediaPlayer2.spotify"); !ok || got != "org.mpris.MediaPlayer2.spotify" {
		t.Fatalf("selectPlayer(lastPlayer) = (%q, %v), want spotify", got, ok)
	}

	// Fallback to Paused over Stopped.
	candsMixed := []playerCandidate{
		{name: "org.mpris.MediaPlayer2.a", status: "Stopped", canControl: true},
		{name: "org.mpris.MediaPlayer2.b", status: "Paused", canControl: true},
	}
	if got, ok := selectPlayer(candsMixed, ""); !ok || got != "org.mpris.MediaPlayer2.b" {
		t.Fatalf("selectPlayer(paused) = (%q, %v), want b", got, ok)
	}

	// Uncontrollable players are skipped.
	candsNone := []playerCandidate{
		{name: "org.mpris.MediaPlayer2.a", status: "Playing", canControl: false},
	}
	if got, ok := selectPlayer(candsNone, ""); ok {
		t.Fatalf("selectPlayer(uncontrollable) = (%q, true), want false", got)
	}
}

func TestMprisPlayerEmitsMappedKeys(t *testing.T) {
	var got []uint8
	r := &Receiver{
		onKey: func(k uint8) { got = append(got, k) },
	}
	p := mprisPlayer{r: r}
	p.Play()
	p.Pause()
	p.PlayPause()
	p.Next()
	p.Previous()
	p.Stop()

	want := []uint8{
		udpstream.MediaKeyPlayPause,
		udpstream.MediaKeyPlayPause,
		udpstream.MediaKeyPlayPause,
		udpstream.MediaKeyNext,
		udpstream.MediaKeyPrevious,
		udpstream.MediaKeyStop,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("emitted keys = %v, want %v", got, want)
	}
}

func TestMapEvdevKey(t *testing.T) {
	tests := []struct {
		code uint16
		want uint8
		ok   bool
	}{
		{keyPlayPause, udpstream.MediaKeyPlayPause, true},
		{keyPlayCD, udpstream.MediaKeyPlayPause, true},
		{keyPauseCD, udpstream.MediaKeyPlayPause, true},
		{keyPlay, udpstream.MediaKeyPlayPause, true},
		{keyPause, udpstream.MediaKeyPlayPause, true},
		{keyNextSong, udpstream.MediaKeyNext, true},
		{keyPreviousSong, udpstream.MediaKeyPrevious, true},
		{keyStopCD, udpstream.MediaKeyStop, true},
		{115, 0, false}, // KEY_VOLUMEUP ignored
	}
	for _, tc := range tests {
		got, ok := mapEvdevKey(tc.code)
		if got != tc.want || ok != tc.ok {
			t.Errorf("mapEvdevKey(%d) = (%d, %v), want (%d, %v)", tc.code, got, ok, tc.want, tc.ok)
		}
	}
}

func TestMatchesDeviceHintAndFindAVRCP(t *testing.T) {
	if !matchesDeviceHint("Headset Pro (AVRCP)", "Headset Pro") {
		t.Fatal("expected exact base match")
	}
	if !matchesDeviceHint("Headset Pro (AVRCP)", "Headset") {
		t.Fatal("expected substring hint match")
	}
	if !matchesDeviceHint("Headset Pro (AVRCP)", "") {
		t.Fatal("expected empty hint to match any AVRCP device")
	}
	if matchesDeviceHint("Headset Pro (AVRCP)", "USB-C Speakers") {
		t.Fatal("did not expect non-matching playback device to match")
	}
	if matchesDeviceHint("AT Translated Set 2 keyboard", "") {
		t.Fatal("did not expect non-AVRCP keyboard to match")
	}

	root := t.TempDir()
	kbd := filepath.Join(root, "event0", "device")
	avrcp := filepath.Join(root, "event23", "device")
	if err := os.MkdirAll(kbd, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(avrcp, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(kbd, "name"), []byte("USB Keyboard\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(avrcp, "name"), []byte("Bluetooth Earbuds (AVRCP)\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	dev, ok := findAVRCPDevice(root, "Bluetooth Earbuds")
	if !ok || dev.devPath != "/dev/input/event23" {
		t.Fatalf("findAVRCPDevice = (%+v, %v), want /dev/input/event23", dev, ok)
	}
	if _, ok := findAVRCPDevice(root, "USB-C DAC"); ok {
		t.Fatal("expected no match for unrelated USB-C DAC hint")
	}
}

func TestCrossSourceDedup(t *testing.T) {
	var got []uint8
	r := &Receiver{
		onKey: func(k uint8) { got = append(got, k) },
	}
	r.emitFrom("AVRCP evdev", udpstream.MediaKeyPlayPause)
	r.emitFrom("MPRIS2", udpstream.MediaKeyPlayPause) // duplicate from second source within window
	r.emitFrom("AVRCP evdev", udpstream.MediaKeyPlayPause) // legitimate second tap from same source

	want := []uint8{udpstream.MediaKeyPlayPause, udpstream.MediaKeyPlayPause}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("emitted keys = %v, want %v", got, want)
	}
}

func TestReceiverSetActiveConcurrentCloseDoesNotLeakGrabber(t *testing.T) {
	for i := 0; i < 20; i++ {
		r := &Receiver{
			grabber: newAVRCPGrabber(nil),
		}
		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			r.SetDeviceHint("NoSuchHeadsetXYZ")
			r.SetActive(true)
		}()
		go func() {
			defer wg.Done()
			r.SetDeviceHint("OtherHeadsetXYZ")
		}()
		go func() {
			defer wg.Done()
			r.Close()
		}()
		wg.Wait()

		r.grabber.mu.Lock()
		active := r.grabber.active
		r.grabber.mu.Unlock()
		if active {
			t.Fatalf("iteration %d: avrcpGrabber remained active after Receiver.Close()", i)
		}
	}
}
