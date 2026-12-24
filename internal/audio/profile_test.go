package audio

import "testing"

func TestLatencyProfileLookup(t *testing.T) {
	profs := LatencyProfiles()
	if len(profs) != 4 {
		t.Fatalf("expected 4 profiles, got %d", len(profs))
	}

	for _, want := range profs {
		if !ValidLatencyMode(want.Mode) {
			t.Errorf("ValidLatencyMode(%d) = false", want.Mode)
		}
		got := ProfileForMode(want.Mode)
		if got.Name != want.Name || got.ClientBufferMs != want.ClientBufferMs {
			t.Errorf("ProfileForMode(%d) = %+v, want %+v", want.Mode, got, want)
		}
		parsed, ok := ParseLatencyMode(" " + want.Name + " ")
		if !ok || parsed.Mode != want.Mode {
			t.Errorf("ParseLatencyMode(%q) = (%+v, %v), want mode %d", want.Name, parsed, ok, want.Mode)
		}
	}

	if ValidLatencyMode(0) || ValidLatencyMode(99) {
		t.Error("expected 0 and 99 to be invalid latency modes")
	}
	if _, ok := ParseLatencyMode("unknown"); ok {
		t.Error("expected unknown mode to fail ParseLatencyMode")
	}
	if def := ProfileForMode(99); def.Mode != LatencyModeLow {
		t.Errorf("unknown mode fallback = %v, want Low", def.Mode)
	}
}

func TestModeForLatencyMs(t *testing.T) {
	cases := []struct {
		ms   int
		want LatencyMode
	}{
		{5, LatencyModeTurbo},
		{7, LatencyModeTurbo},
		{10, LatencyModeLow},
		{15, LatencyModeLow},
		{30, LatencyModeNormal},
		{50, LatencyModeNormal},
		{75, LatencyModeSmooth},
		{100, LatencyModeSmooth},
	}
	for _, tc := range cases {
		if got := ModeForLatencyMs(tc.ms).Mode; got != tc.want {
			t.Errorf("ModeForLatencyMs(%d) = %d, want %d", tc.ms, got, tc.want)
		}
	}
}
