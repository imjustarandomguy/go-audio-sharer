//go:build !linux

package mic

import "context"

type noopProfileSwitcher struct{}

func newProfileSwitcher() profileSwitcher { return noopProfileSwitcher{} }

func (noopProfileSwitcher) SwitchToHeadset(_ context.Context, _ string) (bool, string) {
	return false, ""
}

func (noopProfileSwitcher) Restore() bool { return false }
