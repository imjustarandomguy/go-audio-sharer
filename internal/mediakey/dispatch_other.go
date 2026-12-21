//go:build !linux

package mediakey

// Dispatcher is a no-op stub on non-Linux platforms.
type Dispatcher struct{}

func NewDispatcher() *Dispatcher      { return &Dispatcher{} }
func (*Dispatcher) Dispatch(_ uint8) error { return nil }
func (*Dispatcher) Close()            {}
