package power

import "testing"

func TestReleaseNilAndIdempotent(t *testing.T) {
	var nilInh *SleepInhibitor
	nilInh.Release()

	inh := &SleepInhibitor{}
	inh.Release()
	inh.Release()
}
