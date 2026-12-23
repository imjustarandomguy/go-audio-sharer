package power

import "testing"

func TestReleaseNilAndIdempotent(t *testing.T) {
	var nilInh *SleepInhibitor
	nilInh.Release()

	inh := &SleepInhibitor{logindFD: -1}
	inh.Release()
	inh.Release()
}
