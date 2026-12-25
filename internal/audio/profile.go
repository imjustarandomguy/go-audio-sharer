package audio

import (
	"strings"
)

// LatencyMode identifies one of the named end-to-end streaming latency presets
// shared between server and client.
type LatencyMode uint8

const (
	LatencyModeTurbo  LatencyMode = 1 // Wired / lowest latency
	LatencyModeLow    LatencyMode = 2 // Default balanced low latency
	LatencyModeNormal LatencyMode = 3 // Wi-Fi friendly
	LatencyModeSmooth LatencyMode = 4 // Congested / lossy networks
)

// LatencyProfile holds the server-side capture and client-side playback buffer
// parameters for a named LatencyMode.
type LatencyProfile struct {
	Mode           LatencyMode
	Name           string // stable config / CLI identifier ("turbo", "low", "normal", "smooth")
	Label          string // human-readable tray label
	ServerBufferMs int
	ServerPeriods  int
	ClientBufferMs int
	ClientPeriodMs int
	ClientPeriods  int
}

var latencyProfiles = []LatencyProfile{
	{
		Mode:           LatencyModeTurbo,
		Name:           "turbo",
		Label:          "Turbo (Wired)",
		ServerBufferMs: 5,
		ServerPeriods:  2,
		ClientBufferMs: 5,
		ClientPeriodMs: 5,
		ClientPeriods:  2,
	},
	{
		Mode:           LatencyModeLow,
		Name:           "low",
		Label:          "Low (Balanced)",
		ServerBufferMs: 10,
		ServerPeriods:  2,
		ClientBufferMs: 10,
		ClientPeriodMs: 10,
		ClientPeriods:  2,
	},
	{
		Mode:           LatencyModeNormal,
		Name:           "normal",
		Label:          "Normal (Wi-Fi)",
		ServerBufferMs: 10,
		ServerPeriods:  3,
		ClientBufferMs: 30,
		ClientPeriodMs: 10,
		ClientPeriods:  3,
	},
	{
		Mode:           LatencyModeSmooth,
		Name:           "smooth",
		Label:          "Smooth (High Stability)",
		ServerBufferMs: 20,
		ServerPeriods:  3,
		ClientBufferMs: 75,
		ClientPeriodMs: 10,
		ClientPeriods:  3,
	},
}

// LatencyProfiles returns a copy of all supported latency presets in order.
func LatencyProfiles() []LatencyProfile {
	out := make([]LatencyProfile, len(latencyProfiles))
	copy(out, latencyProfiles)
	return out
}

// ValidLatencyMode reports whether m is a recognized LatencyMode.
func ValidLatencyMode(m LatencyMode) bool {
	return m >= LatencyModeTurbo && m <= LatencyModeSmooth
}

// ProfileForMode returns the LatencyProfile for m, defaulting to Low if unknown.
func ProfileForMode(m LatencyMode) LatencyProfile {
	for _, p := range latencyProfiles {
		if p.Mode == m {
			return p
		}
	}
	return latencyProfiles[1] // Low
}

// ParseLatencyMode parses a preset name ("turbo", "low", "normal", "smooth"),
// case-insensitively.
func ParseLatencyMode(s string) (LatencyProfile, bool) {
	key := strings.ToLower(strings.TrimSpace(s))
	for _, p := range latencyProfiles {
		if p.Name == key {
			return p, true
		}
	}
	return LatencyProfile{}, false
}

// ModeForLatencyMs maps an existing millisecond latency target onto the closest
// named preset for display and default period tuning.
func ModeForLatencyMs(ms int) LatencyProfile {
	switch {
	case ms <= 7:
		return ProfileForMode(LatencyModeTurbo)
	case ms <= 18:
		return ProfileForMode(LatencyModeLow)
	case ms <= 50:
		return ProfileForMode(LatencyModeNormal)
	default:
		return ProfileForMode(LatencyModeSmooth)
	}
}
