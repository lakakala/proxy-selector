// Package speedtest implements a lightweight binary TCP protocol, server, and
// client for accurate latency, jitter, and download/upload bandwidth probing.
package speedtest

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
)

const (
	ProtocolVersion uint16 = 1

	frameHeaderSize   = 8
	DefaultChunkSize  = 64 * 1024
	MinChunkSize      = 4 * 1024
	MaxChunkSize      = 256 * 1024
	MaxControlPayload = 64 * 1024

	helloPayloadSize        = 56
	helloAckPayloadSize     = 32
	pingPayloadSize         = 12
	pongPayloadSize         = 20
	downloadReqPayloadSize  = 16
	downloadDonePayloadSize = 16
	uploadReqPayloadSize    = 20
	uploadReadyPayloadSize  = 16
	uploadEndPayloadSize    = 16
	uploadResultPayloadSize = 32

	randomPoolSize = 1024 * 1024
)

var (
	protocolMagic  = [4]byte{'P', 'S', 'S', 'T'}
	authDomainSalt = []byte("PSST-v1")
	randomPool     [randomPoolSize + MaxChunkSize]byte
)

func init() {
	if _, err := rand.Read(randomPool[:randomPoolSize]); err != nil {
		// Deterministic xorshift64* fallback only if OS entropy source fails.
		var state uint64 = 0x9e3779b97f4a7c15
		for i := 0; i < randomPoolSize; i += 8 {
			state ^= state >> 12
			state ^= state << 25
			state ^= state >> 27
			binary.LittleEndian.PutUint64(randomPool[i:], state*0x2545f4914f6cdd1d)
		}
	}
	copy(randomPool[randomPoolSize:], randomPool[:MaxChunkSize])
}

func randomPayload(offset, size int) []byte {
	start := offset % randomPoolSize
	if start < 0 {
		start += randomPoolSize
	}
	return randomPool[start : start+size]
}

const (
	MsgHello        uint8 = 0x01
	MsgHelloAck     uint8 = 0x02
	MsgPing         uint8 = 0x03
	MsgPong         uint8 = 0x04
	MsgDownloadReq  uint8 = 0x10
	MsgDataChunk    uint8 = 0x11
	MsgDownloadDone uint8 = 0x12
	MsgUploadReq    uint8 = 0x20
	MsgUploadReady  uint8 = 0x21
	MsgUploadEnd    uint8 = 0x22
	MsgUploadResult uint8 = 0x23
	MsgBye          uint8 = 0x30
	MsgError        uint8 = 0x7F
)

const (
	ErrCodeOK                 uint16 = 0
	ErrCodeBadProtocol        uint16 = 1
	ErrCodeUnsupportedVersion uint16 = 2
	ErrCodeUnauthorized       uint16 = 3
	ErrCodeInvalidRequest     uint16 = 4
	ErrCodeServerBusy         uint16 = 5
	ErrCodeInternal           uint16 = 6
)

// ProtocolError represents an error returned by the probe server over the wire.
type ProtocolError struct {
	Code    uint16
	Message string
}

func (e *ProtocolError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("speedtest server error (code=%d): %s", e.Code, e.Message)
	}
	return fmt.Sprintf("speedtest server error (code=%d)", e.Code)
}

type frameHeader struct {
	Type   uint8
	Flags  uint8
	Length uint32
}

func writeFrame(w io.Writer, msgType uint8, payload []byte) error {
	if len(payload) <= 256 {
		var buf [frameHeaderSize + 256]byte
		buf[0] = msgType
		binary.BigEndian.PutUint32(buf[4:8], uint32(len(payload)))
		copy(buf[frameHeaderSize:], payload)
		return writeAll(w, buf[:frameHeaderSize+len(payload)])
	}
	var hdr [frameHeaderSize]byte
	hdr[0] = msgType
	binary.BigEndian.PutUint32(hdr[4:8], uint32(len(payload)))
	bufs := net.Buffers{hdr[:], payload}
	_, err := bufs.WriteTo(w)
	return err
}

func writeAll(w io.Writer, b []byte) error {
	for len(b) > 0 {
		n, err := w.Write(b)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}

func readHeader(r io.Reader) (frameHeader, error) {
	var hdr [frameHeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return frameHeader{}, err
	}
	return frameHeader{
		Type:   hdr[0],
		Flags:  hdr[1],
		Length: binary.BigEndian.Uint32(hdr[4:8]),
	}, nil
}

func readControlPayload(r io.Reader, length uint32) ([]byte, error) {
	if length > MaxControlPayload {
		return nil, fmt.Errorf("control frame payload %d exceeds maximum %d", length, MaxControlPayload)
	}
	if length == 0 {
		return nil, nil
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, err
	}
	return payload, nil
}

func computeAuthTag(token string, nonce [16]byte) [32]byte {
	mac := hmac.New(sha256.New, []byte(token))
	_, _ = mac.Write(authDomainSalt)
	_, _ = mac.Write(nonce[:])
	var tag [32]byte
	copy(tag[:], mac.Sum(nil))
	return tag
}

func verifyAuthTag(token string, nonce [16]byte, got [32]byte) bool {
	if token == "" {
		return false
	}
	expected := computeAuthTag(token, nonce)
	return hmac.Equal(expected[:], got[:])
}

type helloMsg struct {
	Version uint16
	Flags   uint16
	Nonce   [16]byte
	AuthTag [32]byte
}

func encodeHello(m helloMsg) [helloPayloadSize]byte {
	var b [helloPayloadSize]byte
	copy(b[0:4], protocolMagic[:])
	binary.BigEndian.PutUint16(b[4:6], m.Version)
	binary.BigEndian.PutUint16(b[6:8], m.Flags)
	copy(b[8:24], m.Nonce[:])
	copy(b[24:56], m.AuthTag[:])
	return b
}

func decodeHello(b []byte) (helloMsg, error) {
	if len(b) != helloPayloadSize {
		return helloMsg{}, errors.New("invalid hello payload length")
	}
	if b[0] != protocolMagic[0] || b[1] != protocolMagic[1] || b[2] != protocolMagic[2] || b[3] != protocolMagic[3] {
		return helloMsg{}, errors.New("invalid protocol magic")
	}
	var m helloMsg
	m.Version = binary.BigEndian.Uint16(b[4:6])
	m.Flags = binary.BigEndian.Uint16(b[6:8])
	copy(m.Nonce[:], b[8:24])
	copy(m.AuthTag[:], b[24:56])
	return m, nil
}

type helloAckMsg struct {
	Version        uint16
	Status         uint16
	MaxDownloadB   uint64
	MaxDownloadMS  uint32
	MaxUploadB     uint64
	MaxUploadMS    uint32
	MaxPingCount   uint16
}

func encodeHelloAck(m helloAckMsg) [helloAckPayloadSize]byte {
	var b [helloAckPayloadSize]byte
	binary.BigEndian.PutUint16(b[0:2], m.Version)
	binary.BigEndian.PutUint16(b[2:4], m.Status)
	binary.BigEndian.PutUint64(b[4:12], m.MaxDownloadB)
	binary.BigEndian.PutUint32(b[12:16], m.MaxDownloadMS)
	binary.BigEndian.PutUint64(b[16:24], m.MaxUploadB)
	binary.BigEndian.PutUint32(b[24:28], m.MaxUploadMS)
	binary.BigEndian.PutUint16(b[28:30], m.MaxPingCount)
	return b
}

func decodeHelloAck(b []byte) (helloAckMsg, error) {
	if len(b) != helloAckPayloadSize {
		return helloAckMsg{}, errors.New("invalid hello_ack payload length")
	}
	return helloAckMsg{
		Version:       binary.BigEndian.Uint16(b[0:2]),
		Status:        binary.BigEndian.Uint16(b[2:4]),
		MaxDownloadB:  binary.BigEndian.Uint64(b[4:12]),
		MaxDownloadMS: binary.BigEndian.Uint32(b[12:16]),
		MaxUploadB:    binary.BigEndian.Uint64(b[16:24]),
		MaxUploadMS:   binary.BigEndian.Uint32(b[24:28]),
		MaxPingCount:  binary.BigEndian.Uint16(b[28:30]),
	}, nil
}

type pingMsg struct {
	Seq          uint32
	ClientMonoNS uint64
}

func encodePing(m pingMsg) [pingPayloadSize]byte {
	var b [pingPayloadSize]byte
	binary.BigEndian.PutUint32(b[0:4], m.Seq)
	binary.BigEndian.PutUint64(b[4:12], m.ClientMonoNS)
	return b
}

func decodePing(b []byte) (pingMsg, error) {
	if len(b) != pingPayloadSize {
		return pingMsg{}, errors.New("invalid ping payload length")
	}
	return pingMsg{
		Seq:          binary.BigEndian.Uint32(b[0:4]),
		ClientMonoNS: binary.BigEndian.Uint64(b[4:12]),
	}, nil
}

type pongMsg struct {
	Seq          uint32
	ClientMonoNS uint64
	ServerProcNS uint64
}

func encodePong(m pongMsg) [pongPayloadSize]byte {
	var b [pongPayloadSize]byte
	binary.BigEndian.PutUint32(b[0:4], m.Seq)
	binary.BigEndian.PutUint64(b[4:12], m.ClientMonoNS)
	binary.BigEndian.PutUint64(b[12:20], m.ServerProcNS)
	return b
}

func decodePong(b []byte) (pongMsg, error) {
	if len(b) != pongPayloadSize {
		return pongMsg{}, errors.New("invalid pong payload length")
	}
	return pongMsg{
		Seq:          binary.BigEndian.Uint32(b[0:4]),
		ClientMonoNS: binary.BigEndian.Uint64(b[4:12]),
		ServerProcNS: binary.BigEndian.Uint64(b[12:20]),
	}, nil
}

type downloadReqMsg struct {
	MaxBytes      uint64
	MaxDurationMS uint32
	ChunkSize     uint32
}

func encodeDownloadReq(m downloadReqMsg) [downloadReqPayloadSize]byte {
	var b [downloadReqPayloadSize]byte
	binary.BigEndian.PutUint64(b[0:8], m.MaxBytes)
	binary.BigEndian.PutUint32(b[8:12], m.MaxDurationMS)
	binary.BigEndian.PutUint32(b[12:16], m.ChunkSize)
	return b
}

func decodeDownloadReq(b []byte) (downloadReqMsg, error) {
	if len(b) != downloadReqPayloadSize {
		return downloadReqMsg{}, errors.New("invalid download_req payload length")
	}
	return downloadReqMsg{
		MaxBytes:      binary.BigEndian.Uint64(b[0:8]),
		MaxDurationMS: binary.BigEndian.Uint32(b[8:12]),
		ChunkSize:     binary.BigEndian.Uint32(b[12:16]),
	}, nil
}

type downloadDoneMsg struct {
	SentBytes  uint64
	DurationNS uint64
}

func encodeDownloadDone(m downloadDoneMsg) [downloadDonePayloadSize]byte {
	var b [downloadDonePayloadSize]byte
	binary.BigEndian.PutUint64(b[0:8], m.SentBytes)
	binary.BigEndian.PutUint64(b[8:16], m.DurationNS)
	return b
}

func decodeDownloadDone(b []byte) (downloadDoneMsg, error) {
	if len(b) != downloadDonePayloadSize {
		return downloadDoneMsg{}, errors.New("invalid download_done payload length")
	}
	return downloadDoneMsg{
		SentBytes:  binary.BigEndian.Uint64(b[0:8]),
		DurationNS: binary.BigEndian.Uint64(b[8:16]),
	}, nil
}

type uploadReqMsg struct {
	MaxBytes      uint64
	MaxDurationMS uint32
	WarmupMS      uint32
	ChunkSize     uint32
}

func encodeUploadReq(m uploadReqMsg) [uploadReqPayloadSize]byte {
	var b [uploadReqPayloadSize]byte
	binary.BigEndian.PutUint64(b[0:8], m.MaxBytes)
	binary.BigEndian.PutUint32(b[8:12], m.MaxDurationMS)
	binary.BigEndian.PutUint32(b[12:16], m.WarmupMS)
	binary.BigEndian.PutUint32(b[16:20], m.ChunkSize)
	return b
}

func decodeUploadReq(b []byte) (uploadReqMsg, error) {
	if len(b) != uploadReqPayloadSize {
		return uploadReqMsg{}, errors.New("invalid upload_req payload length")
	}
	return uploadReqMsg{
		MaxBytes:      binary.BigEndian.Uint64(b[0:8]),
		MaxDurationMS: binary.BigEndian.Uint32(b[8:12]),
		WarmupMS:      binary.BigEndian.Uint32(b[12:16]),
		ChunkSize:     binary.BigEndian.Uint32(b[16:20]),
	}, nil
}

type uploadReadyMsg struct {
	AllowedBytes      uint64
	AllowedDurationMS uint32
	ChunkSize         uint32
}

func encodeUploadReady(m uploadReadyMsg) [uploadReadyPayloadSize]byte {
	var b [uploadReadyPayloadSize]byte
	binary.BigEndian.PutUint64(b[0:8], m.AllowedBytes)
	binary.BigEndian.PutUint32(b[8:12], m.AllowedDurationMS)
	binary.BigEndian.PutUint32(b[12:16], m.ChunkSize)
	return b
}

func decodeUploadReady(b []byte) (uploadReadyMsg, error) {
	if len(b) != uploadReadyPayloadSize {
		return uploadReadyMsg{}, errors.New("invalid upload_ready payload length")
	}
	return uploadReadyMsg{
		AllowedBytes:      binary.BigEndian.Uint64(b[0:8]),
		AllowedDurationMS: binary.BigEndian.Uint32(b[8:12]),
		ChunkSize:         binary.BigEndian.Uint32(b[12:16]),
	}, nil
}

type uploadEndMsg struct {
	SentBytes  uint64
	DurationNS uint64
}

func encodeUploadEnd(m uploadEndMsg) [uploadEndPayloadSize]byte {
	var b [uploadEndPayloadSize]byte
	binary.BigEndian.PutUint64(b[0:8], m.SentBytes)
	binary.BigEndian.PutUint64(b[8:16], m.DurationNS)
	return b
}

func decodeUploadEnd(b []byte) (uploadEndMsg, error) {
	if len(b) != uploadEndPayloadSize {
		return uploadEndMsg{}, errors.New("invalid upload_end payload length")
	}
	return uploadEndMsg{
		SentBytes:  binary.BigEndian.Uint64(b[0:8]),
		DurationNS: binary.BigEndian.Uint64(b[8:16]),
	}, nil
}

type uploadResultMsg struct {
	RecvBytes   uint64
	TotalNS     uint64
	SteadyBytes uint64
	SteadyNS    uint64
}

func encodeUploadResult(m uploadResultMsg) [uploadResultPayloadSize]byte {
	var b [uploadResultPayloadSize]byte
	binary.BigEndian.PutUint64(b[0:8], m.RecvBytes)
	binary.BigEndian.PutUint64(b[8:16], m.TotalNS)
	binary.BigEndian.PutUint64(b[16:24], m.SteadyBytes)
	binary.BigEndian.PutUint64(b[24:32], m.SteadyNS)
	return b
}

func decodeUploadResult(b []byte) (uploadResultMsg, error) {
	if len(b) != uploadResultPayloadSize {
		return uploadResultMsg{}, errors.New("invalid upload_result payload length")
	}
	return uploadResultMsg{
		RecvBytes:   binary.BigEndian.Uint64(b[0:8]),
		TotalNS:     binary.BigEndian.Uint64(b[8:16]),
		SteadyBytes: binary.BigEndian.Uint64(b[16:24]),
		SteadyNS:    binary.BigEndian.Uint64(b[24:32]),
	}, nil
}

func encodeError(code uint16, msg string) []byte {
	if len(msg) > 1024 {
		msg = msg[:1024]
	}
	b := make([]byte, 4+len(msg))
	binary.BigEndian.PutUint16(b[0:2], code)
	binary.BigEndian.PutUint16(b[2:4], uint16(len(msg)))
	copy(b[4:], msg)
	return b
}

func decodeError(b []byte) *ProtocolError {
	if len(b) < 4 {
		return &ProtocolError{Code: ErrCodeBadProtocol, Message: "malformed error frame"}
	}
	code := binary.BigEndian.Uint16(b[0:2])
	msgLen := int(binary.BigEndian.Uint16(b[2:4]))
	if 4+msgLen > len(b) {
		msgLen = len(b) - 4
	}
	return &ProtocolError{Code: code, Message: string(b[4 : 4+msgLen])}
}

func normalizeChunkSize(requested uint32) int {
	if requested == 0 {
		return DefaultChunkSize
	}
	if requested < MinChunkSize {
		return MinChunkSize
	}
	if requested > MaxChunkSize {
		return MaxChunkSize
	}
	return int(requested)
}

func setTCPNoDelay(conn net.Conn) {
	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}
}
