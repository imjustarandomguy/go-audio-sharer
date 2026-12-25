//go:build linux

package mic

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestHasActiveRecorder(t *testing.T) {
	sourcesShort := `
42	alsa_input.pci-0000_00_1f.3.analog-stereo	PipeWire	s32le 2ch 48000Hz	SUSPENDED
72	audio_sharer_mic	PipeWire	s16le 1ch 16000Hz	RUNNING
`

	// Case 1: Only KDE / pavucontrol Peak detect meter attached -> must be false!
	onlyPeakDetect := `
Source Output #101
	Driver: PipeWire
	Owner Module: n/a
	Client: 55
	Source: 72
	Corked: no
	Properties:
		application.name = "PulseAudio Volume Control"
		media.name = "Peak detect"
`
	if hasActiveRecorder(sourcesShort, onlyPeakDetect, "audio_sharer_mic") {
		t.Fatal("expected Peak detect VU meter to be ignored")
	}

	// Case 2: Corked (paused) recording stream -> must be false!
	corkedDiscord := `
Source Output #102
	Driver: PipeWire
	Client: 66
	Source: 72
	Corked: yes
	Properties:
		application.name = "WEBRTC VoiceEngine"
		media.name = "RecordStream"
`
	if hasActiveRecorder(sourcesShort, corkedDiscord, "audio_sharer_mic") {
		t.Fatal("expected corked source-output to be ignored")
	}

	// Case 3: Active recording stream on a DIFFERENT source -> must be false!
	otherSource := `
Source Output #103
	Driver: PipeWire
	Client: 66
	Source: 42
	Corked: no
	Properties:
		application.name = "WEBRTC VoiceEngine"
		media.name = "RecordStream"
`
	if hasActiveRecorder(sourcesShort, otherSource, "audio_sharer_mic") {
		t.Fatal("expected recording on different source to be ignored")
	}

	// Case 4: Active Discord recording on audio_sharer_mic alongside Peak detect -> true!
	activeDiscord := onlyPeakDetect + `
Source Output #104
	Driver: PipeWire
	Client: 88
	Source: 72
	Corked: no
	Properties:
		application.name = "WEBRTC VoiceEngine"
		media.name = "RecordStream"
`
	if !hasActiveRecorder(sourcesShort, activeDiscord, "audio_sharer_mic") {
		t.Fatal("expected active Discord source-output on audio_sharer_mic to return true")
	}
}

func TestRunDemandWatcherStopDebounce(t *testing.T) {
	var active atomic.Bool
	eventsCh := make(chan struct{}, 4)

	var (
		mu          sync.Mutex
		transitions []bool
	)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runDemandWatcher(
			ctx,
			eventsCh,
			time.Hour,
			60*time.Millisecond,
			func() bool { return active.Load() },
			func(v bool) {
				mu.Lock()
				transitions = append(transitions, v)
				mu.Unlock()
			},
		)
	}()

	// Become active -> immediate true.
	active.Store(true)
	eventsCh <- struct{}{}
	time.Sleep(15 * time.Millisecond)

	// Briefly drop for 20 ms (< 60 ms debounce) and resume -> must NOT flap to false!
	active.Store(false)
	eventsCh <- struct{}{}
	time.Sleep(20 * time.Millisecond)
	active.Store(true)
	eventsCh <- struct{}{}
	time.Sleep(70 * time.Millisecond)

	mu.Lock()
	if len(transitions) != 1 || !transitions[0] {
		t.Fatalf("expected no flap during brief drop, got transitions=%v", transitions)
	}
	mu.Unlock()

	// Now drop persistently -> after 60 ms debounce must emit false.
	active.Store(false)
	eventsCh <- struct{}{}
	time.Sleep(100 * time.Millisecond)

	cancel()
	<-done

	mu.Lock()
	defer mu.Unlock()
	if len(transitions) != 2 || !transitions[0] || transitions[1] {
		t.Fatalf("transitions = %v, want [true false]", transitions)
	}
}

func TestParseCardsAndSelectBTProfile(t *testing.T) {
	pactlCards := `
Card #41
	Name: alsa_card.pci-0000_00_1f.3
	Driver: alsa
	Properties:
		device.description = "Built-in Audio"
	Profiles:
		output:analog-stereo: Analog Stereo Output (sinks: 1, sources: 0, priority: 6500, available: yes)
	Active Profile: output:analog-stereo

Card #54
	Name: bluez_card.AC_80_0A_12_34_56
	Driver: module-bluez5-device.c
	Properties:
		device.description = "Wireless Earbuds"
		device.alias = "Wireless Earbuds"
	Profiles:
		off: Off (sinks: 0, sources: 0, priority: 0, available: yes)
		a2dp-sink: High Fidelity Playback (A2DP Sink) (sinks: 1, sources: 0, priority: 16, available: yes)
		a2dp-sink-aac: High Fidelity Playback (A2DP Sink, codec AAC) (sinks: 1, sources: 0, priority: 19, available: yes)
		headset-head-unit-msbc: Headset Head Unit (HSP/HFP, codec mSBC) (sinks: 1, sources: 1, priority: 2, available: yes)
		headset-head-unit: Headset Head Unit (HSP/HFP) (sinks: 1, sources: 1, priority: 1, available: yes)
		headset-head-unit-cvsd: Headset Head Unit (HSP/HFP, codec CVSD) (sinks: 1, sources: 1, priority: 1, available: yes)
	Active Profile: a2dp-sink-aac
	Ports:
		headphone-output: Headphone (type: Headphones, priority: 200, available: yes)
			Properties:
				device.description = "Port Override Should Be Ignored"
				device.alias = "Port Alias Should Be Ignored"
			Part of profile(s): a2dp-sink, a2dp-sink-aac
`

	cards := parseCards(pactlCards)
	if len(cards) != 1 {
		t.Fatalf("parseCards returned %d BT cards, want 1", len(cards))
	}
	if cards[0].Name != "bluez_card.AC_80_0A_12_34_56" || cards[0].Description != "Wireless Earbuds" || cards[0].ActiveProfile != "a2dp-sink-aac" {
		t.Fatalf("parsed card = %+v", cards[0])
	}

	// Matching device filter selects Wireless Earbuds.
	c, ok := selectBTCard(cards, "Earbuds", "")
	if !ok || c.Name != "bluez_card.AC_80_0A_12_34_56" {
		t.Fatalf("selectBTCard(Earbuds) = (%+v, %v)", c, ok)
	}

	// Longer miniaudio sink name containing the card description also matches.
	c, ok = selectBTCard(cards, "Wireless Earbuds Analog Stereo", "")
	if !ok || c.Name != "bluez_card.AC_80_0A_12_34_56" {
		t.Fatalf("selectBTCard(miniaudio sink desc) = (%+v, %v)", c, ok)
	}

	// Non-matching playback device filter (e.g. USB-C wall speakers) must NOT touch BT card!
	if _, ok := selectBTCard(cards, "USB-C", ""); ok {
		t.Fatal("selectBTCard(USB-C) should not match unrelated BT earbuds")
	}

	// Empty filter with bluez_output default sink selects matching BT card.
	if c, ok := selectBTCard(cards, "", "bluez_output.AC_80_0A_12_34_56.1"); !ok || c.Name != "bluez_card.AC_80_0A_12_34_56" {
		t.Fatalf("selectBTCard(defaultSink=bluez_output) = (%+v, %v)", c, ok)
	}

	// Empty filter with non-BT default sink must NOT touch BT card.
	if _, ok := selectBTCard(cards, "", "alsa_output.pci-0000_00_1f.3.analog-stereo"); ok {
		t.Fatal("selectBTCard with ALSA default sink should not switch BT card")
	}

	// Headset profile prefers mSBC when available.
	prof, ok := selectHeadsetProfile(cards[0].Profiles)
	if !ok || prof != "headset-head-unit-msbc" {
		t.Fatalf("selectHeadsetProfile = (%q, %v), want headset-head-unit-msbc", prof, ok)
	}

	// When mSBC is unavailable, fall back to headset-head-unit.
	profsFallback := []btProfile{
		{Name: "a2dp-sink", Available: true},
		{Name: "headset-head-unit-msbc", Available: false},
		{Name: "headset-head-unit", Available: true},
		{Name: "headset-head-unit-cvsd", Available: true},
	}
	if prof, ok := selectHeadsetProfile(profsFallback); !ok || prof != "headset-head-unit" {
		t.Fatalf("selectHeadsetProfile(fallback) = (%q, %v), want headset-head-unit", prof, ok)
	}
}
