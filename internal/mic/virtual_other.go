//go:build !linux

package mic

import (
	"errors"

	"go-audio-sharer/internal/udpstream"
)

// VirtualMic is a no-op stub on non-Linux platforms.
type VirtualMic struct{}

func NewVirtualMic(_ func(active bool)) (*VirtualMic, error) {
	return nil, errors.New("virtual microphone is only supported on Linux")
}

func (*VirtualMic) WriteAudio(_ uint32, _ uint16, _ udpstream.Format, _ []byte) {}
func (*VirtualMic) Close()                                                      {}
