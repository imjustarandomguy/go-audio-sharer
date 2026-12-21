//go:build linux

package mediakey

import (
	"reflect"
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
