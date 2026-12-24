package udpstream

import (
	"encoding/binary"
)

const (
	Magic0          byte  = 'A'
	Magic1          byte  = 'S'
	ProtocolVersion uint8 = 1

	TypeHello       uint8 = 1 // Client -> Server: subscribe / keepalive (12 bytes)
	TypeBye         uint8 = 2 // Client -> Server: clean disconnect (12 bytes)
	TypeAudio       uint8 = 3 // Server -> Client: 16-byte header + raw PCM
	TypeAck         uint8 = 4 // Server -> Client: 16-byte format ack (no payload)
	TypeMediaKey    uint8 = 5 // Client -> Server: 13-byte AVRCP/MPRIS media key event
	TypeMicCtrl     uint8 = 6 // Server -> Client: 13-byte reverse mic enable/disable control
	TypeMicAudio    uint8 = 7 // Client -> Server: 16-byte header + raw reverse mic PCM
	TypeLatencyMode uint8 = 8 // Server -> Client: 13-byte named latency profile control

	MediaKeyPlayPause uint8 = 1
	MediaKeyNext      uint8 = 2
	MediaKeyPrevious  uint8 = 3
	MediaKeyStop      uint8 = 4

	ControlSize     = 12
	MediaKeySize    = 13
	MicCtrlSize     = 13
	LatencyModeSize = 13
	DataHeaderSize  = 16

	// MaxPayloadBytes keeps every UDP datagram (DataHeaderSize + payload <= 1216)
	// comfortably below the 1500-byte Ethernet / IPv6 / PPPoE / VPN MTU so no
	// IP fragmentation occurs.
	MaxPayloadBytes = 1200

	// TargetChunkMs aims for 5 ms PCM packets (960 bytes at 48 kHz stereo 16-bit),
	// keeping every datagram single-MTU and low-latency.
	TargetChunkMs = 5
)

// Format describes the raw signed little-endian PCM stream parameters carried
// in every server packet header.
type Format struct {
	SampleRate    int
	Channels      int
	BitsPerSample int
}

// Valid reports whether f represents a sane PCM audio format.
func (f Format) Valid() bool {
	return f.SampleRate > 0 && f.SampleRate <= 384000 &&
		f.Channels > 0 && f.Channels <= 8 &&
		(f.BitsPerSample == 8 || f.BitsPerSample == 16 || f.BitsPerSample == 24 || f.BitsPerSample == 32)
}

// FrameBytes returns the byte size of one interleaved audio frame.
func (f Format) FrameBytes() int {
	fb := f.Channels * (f.BitsPerSample / 8)
	if fb <= 0 {
		return 2
	}
	return fb
}

// ChunkBytes returns the frame-aligned maximum PCM payload size per UDP packet,
// targeting TargetChunkMs (5 ms) and never exceeding MaxPayloadBytes.
func (f Format) ChunkBytes() int {
	fb := f.FrameBytes()
	maxAligned := (MaxPayloadBytes / fb) * fb
	if maxAligned < fb {
		return fb
	}
	target := int((int64(f.SampleRate) * int64(fb) * TargetChunkMs) / 1000)
	target = (target / fb) * fb
	if target < fb {
		target = fb
	}
	if target > maxAligned {
		target = maxAligned
	}
	return target
}

// EncodeControl writes a 12-byte HELLO or BYE packet into dst and returns ControlSize.
func EncodeControl(dst []byte, pktType uint8, clientID uint64) int {
	dst[0] = Magic0
	dst[1] = Magic1
	dst[2] = ProtocolVersion
	dst[3] = pktType
	binary.LittleEndian.PutUint64(dst[4:12], clientID)
	return ControlSize
}

// DecodeControl parses a 12-byte HELLO or BYE control packet.
func DecodeControl(b []byte) (pktType uint8, clientID uint64, ok bool) {
	if len(b) < ControlSize || b[0] != Magic0 || b[1] != Magic1 || b[2] != ProtocolVersion {
		return 0, 0, false
	}
	pktType = b[3]
	if pktType != TypeHello && pktType != TypeBye {
		return 0, 0, false
	}
	return pktType, binary.LittleEndian.Uint64(b[4:12]), true
}

// EncodeDataHeader writes a 16-byte AUDIO or ACK header into dst and returns DataHeaderSize.
// Bytes [14:16] carry a per-server-instance boot epoch so clients seamlessly
// resync sequence numbers if the server restarts mid-session.
func EncodeDataHeader(dst []byte, pktType uint8, seq uint32, epoch uint16, f Format) int {
	dst[0] = Magic0
	dst[1] = Magic1
	dst[2] = ProtocolVersion
	dst[3] = pktType
	binary.LittleEndian.PutUint32(dst[4:8], seq)
	binary.LittleEndian.PutUint32(dst[8:12], uint32(f.SampleRate))
	dst[12] = uint8(f.Channels)
	dst[13] = uint8(f.BitsPerSample)
	binary.LittleEndian.PutUint16(dst[14:16], epoch)
	return DataHeaderSize
}

// ValidMediaKey reports whether k is a known media key code.
func ValidMediaKey(k uint8) bool {
	return k >= MediaKeyPlayPause && k <= MediaKeyStop
}

// MediaKeyName returns a human-readable name for a media key code.
func MediaKeyName(k uint8) string {
	switch k {
	case MediaKeyPlayPause:
		return "PlayPause"
	case MediaKeyNext:
		return "Next"
	case MediaKeyPrevious:
		return "Previous"
	case MediaKeyStop:
		return "Stop"
	default:
		return "Unknown"
	}
}

// EncodeMediaKey writes a 13-byte TypeMediaKey packet into dst and returns MediaKeySize.
func EncodeMediaKey(dst []byte, clientID uint64, key uint8) int {
	dst[0] = Magic0
	dst[1] = Magic1
	dst[2] = ProtocolVersion
	dst[3] = TypeMediaKey
	binary.LittleEndian.PutUint64(dst[4:12], clientID)
	dst[12] = key
	return MediaKeySize
}

// DecodeMediaKey parses a 13-byte TypeMediaKey packet.
func DecodeMediaKey(b []byte) (clientID uint64, key uint8, ok bool) {
	if len(b) < MediaKeySize || b[0] != Magic0 || b[1] != Magic1 || b[2] != ProtocolVersion || b[3] != TypeMediaKey {
		return 0, 0, false
	}
	key = b[12]
	if !ValidMediaKey(key) {
		return 0, 0, false
	}
	return binary.LittleEndian.Uint64(b[4:12]), key, true
}

// EncodeMicCtrl writes a 13-byte TypeMicCtrl packet into dst and returns MicCtrlSize.
func EncodeMicCtrl(dst []byte, epoch uint16, enabled bool) int {
	dst[0] = Magic0
	dst[1] = Magic1
	dst[2] = ProtocolVersion
	dst[3] = TypeMicCtrl
	binary.LittleEndian.PutUint16(dst[4:6], epoch)
	clear(dst[6:12])
	if enabled {
		dst[12] = 1
	} else {
		dst[12] = 0
	}
	return MicCtrlSize
}

// DecodeMicCtrl parses a 13-byte TypeMicCtrl packet.
func DecodeMicCtrl(b []byte) (epoch uint16, enabled bool, ok bool) {
	if len(b) < MicCtrlSize || b[0] != Magic0 || b[1] != Magic1 || b[2] != ProtocolVersion || b[3] != TypeMicCtrl {
		return 0, false, false
	}
	if b[12] > 1 {
		return 0, false, false
	}
	return binary.LittleEndian.Uint16(b[4:6]), b[12] == 1, true
}

// EncodeLatencyMode writes a 13-byte TypeLatencyMode packet into dst and
// returns LatencyModeSize.
func EncodeLatencyMode(dst []byte, epoch uint16, mode uint8) int {
	dst[0] = Magic0
	dst[1] = Magic1
	dst[2] = ProtocolVersion
	dst[3] = TypeLatencyMode
	binary.LittleEndian.PutUint16(dst[4:6], epoch)
	clear(dst[6:12])
	dst[12] = mode
	return LatencyModeSize
}

// DecodeLatencyMode parses a 13-byte TypeLatencyMode packet.
func DecodeLatencyMode(b []byte) (epoch uint16, mode uint8, ok bool) {
	if len(b) < LatencyModeSize || b[0] != Magic0 || b[1] != Magic1 || b[2] != ProtocolVersion || b[3] != TypeLatencyMode {
		return 0, 0, false
	}
	if b[12] == 0 {
		return 0, 0, false
	}
	return binary.LittleEndian.Uint16(b[4:6]), b[12], true
}

// DecodeDataPacket parses a server AUDIO or ACK datagram without allocating.
// The returned payload slice aliases b.
func DecodeDataPacket(b []byte) (pktType uint8, seq uint32, epoch uint16, f Format, payload []byte, ok bool) {
	if len(b) < DataHeaderSize || b[0] != Magic0 || b[1] != Magic1 || b[2] != ProtocolVersion {
		return 0, 0, 0, Format{}, nil, false
	}
	pktType = b[3]
	if pktType != TypeAudio && pktType != TypeAck {
		return 0, 0, 0, Format{}, nil, false
	}
	seq = binary.LittleEndian.Uint32(b[4:8])
	f = Format{
		SampleRate:    int(binary.LittleEndian.Uint32(b[8:12])),
		Channels:      int(b[12]),
		BitsPerSample: int(b[13]),
	}
	epoch = binary.LittleEndian.Uint16(b[14:16])
	if !f.Valid() {
		return 0, 0, 0, Format{}, nil, false
	}
	return pktType, seq, epoch, f, b[DataHeaderSize:], true
}

// DecodeMicAudioPacket parses a client TypeMicAudio datagram without allocating.
// The returned payload slice aliases b.
func DecodeMicAudioPacket(b []byte) (seq uint32, epoch uint16, f Format, payload []byte, ok bool) {
	if len(b) < DataHeaderSize || b[0] != Magic0 || b[1] != Magic1 || b[2] != ProtocolVersion || b[3] != TypeMicAudio {
		return 0, 0, Format{}, nil, false
	}
	seq = binary.LittleEndian.Uint32(b[4:8])
	f = Format{
		SampleRate:    int(binary.LittleEndian.Uint32(b[8:12])),
		Channels:      int(b[12]),
		BitsPerSample: int(b[13]),
	}
	epoch = binary.LittleEndian.Uint16(b[14:16])
	if !f.Valid() {
		return 0, 0, Format{}, nil, false
	}
	return seq, epoch, f, b[DataHeaderSize:], true
}
