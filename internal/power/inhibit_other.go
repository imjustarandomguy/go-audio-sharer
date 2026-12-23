//go:build !linux

package power

// SleepInhibitor is a no-op stub on non-Linux platforms.
type SleepInhibitor struct{}

func Acquire(_, _ string) *SleepInhibitor { return &SleepInhibitor{} }
func (*SleepInhibitor) Release()          {}
