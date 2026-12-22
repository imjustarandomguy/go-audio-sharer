//go:build !linux

package mediakey

// Receiver is a no-op stub on non-Linux platforms.
type Receiver struct{}

func NewReceiver(_ func(key uint8)) (*Receiver, error) { return &Receiver{}, nil }
func (*Receiver) SetHandler(_ func(key uint8))          {}
func (*Receiver) SetDeviceHint(_ string)                {}
func (*Receiver) SetActive(_ bool)                      {}
func (*Receiver) Close()                                {}
