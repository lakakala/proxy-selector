package speedtest

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
)

// DialFunc opens a TCP connection to addr (e.g. via an upstream proxy dialer).
type DialFunc func(ctx context.Context, addr string) (net.Conn, error)

// ClientConfig configures a single PSST v1 probe execution.
type ClientConfig struct {
	Server           string
	Token            string
	PingCount        int
	DownloadBytes    ByteSize
	DownloadDuration time.Duration
	UploadBytes      ByteSize
	UploadDuration   time.Duration
	WarmupDuration   time.Duration
	ChunkSize        int
}

func (c ClientConfig) Validate() error {
	host, portStr, err := net.SplitHostPort(strings.TrimSpace(c.Server))
	if err != nil || strings.TrimSpace(host) == "" {
		return fmt.Errorf("speedtest server %q must be host:port", c.Server)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return fmt.Errorf("speedtest server %q has invalid port", c.Server)
	}
	if strings.TrimSpace(c.Token) == "" {
		return errors.New("speedtest token must be non-empty")
	}
	if c.PingCount < 0 {
		return errors.New("speedtest ping_count must be nonnegative")
	}
	if c.DownloadDuration < 0 {
		return errors.New("speedtest download_duration must be nonnegative")
	}
	if c.UploadDuration < 0 {
		return errors.New("speedtest upload_duration must be nonnegative")
	}
	if c.WarmupDuration < 0 {
		return errors.New("speedtest warmup_duration must be nonnegative")
	}
	if c.ChunkSize < 0 || c.ChunkSize > MaxChunkSize {
		return fmt.Errorf("speedtest chunk_size must be between 0 and %d", MaxChunkSize)
	}
	return nil
}

func (c ClientConfig) downloadEnabled() bool {
	return c.DownloadBytes > 0 && c.DownloadDuration > 0
}

func (c ClientConfig) uploadEnabled() bool {
	return c.UploadBytes > 0 && c.UploadDuration > 0
}

// Probe runs handshake, Ping/Pong RTT sampling, and any configured download/upload
// bandwidth tests on a single TCP connection.
func Probe(ctx context.Context, dial DialFunc, cfg ClientConfig) (Result, error) {
	if err := cfg.Validate(); err != nil {
		return Result{}, err
	}
	if cfg.PingCount <= 0 {
		cfg.PingCount = 5
	}
	return runProbe(ctx, dial, cfg, true, cfg.downloadEnabled(), cfg.uploadEnabled())
}

// ProbeRTT runs handshake and Ping/Pong RTT/jitter sampling without bulk transfers.
func ProbeRTT(ctx context.Context, dial DialFunc, cfg ClientConfig) (Result, error) {
	if err := cfg.Validate(); err != nil {
		return Result{}, err
	}
	if cfg.PingCount <= 0 {
		cfg.PingCount = 5
	}
	return runProbe(ctx, dial, cfg, true, false, false)
}

// ProbeBandwidth runs handshake and the configured download/upload bandwidth tests.
func ProbeBandwidth(ctx context.Context, dial DialFunc, cfg ClientConfig) (Result, error) {
	if err := cfg.Validate(); err != nil {
		return Result{}, err
	}
	return runProbe(ctx, dial, cfg, false, cfg.downloadEnabled(), cfg.uploadEnabled())
}

type session struct {
	conn net.Conn
	br   *bufio.Reader
	caps helloAckMsg
	stop func() bool
}

func (s *session) close() {
	if s.stop != nil {
		s.stop()
	}
	_ = s.conn.Close()
}

func openSession(ctx context.Context, dial DialFunc, cfg ClientConfig) (*session, time.Duration, time.Duration, error) {
	if dial == nil {
		d := &net.Dialer{}
		dial = func(dialCtx context.Context, addr string) (net.Conn, error) {
			return d.DialContext(dialCtx, "tcp", addr)
		}
	}
	dialStart := time.Now()
	conn, err := dial(ctx, strings.TrimSpace(cfg.Server))
	if err != nil {
		return nil, 0, 0, err
	}
	connectLatency := time.Since(dialStart)
	setTCPNoDelay(conn)

	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			stop()
			_ = conn.Close()
			return nil, connectLatency, 0, err
		}
	}

	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		stop()
		_ = conn.Close()
		return nil, connectLatency, 0, err
	}
	hello := encodeHello(helloMsg{
		Version: ProtocolVersion,
		Nonce:   nonce,
		AuthTag: computeAuthTag(cfg.Token, nonce),
	})
	br := bufio.NewReaderSize(conn, 64*1024)

	hsStart := time.Now()
	if err := writeFrame(conn, MsgHello, hello[:]); err != nil {
		stop()
		_ = conn.Close()
		return nil, connectLatency, 0, err
	}
	hdr, body, err := readControlFrame(br)
	if err != nil {
		stop()
		_ = conn.Close()
		return nil, connectLatency, 0, err
	}
	handshakeLatency := time.Since(hsStart)

	if hdr.Type == MsgError {
		stop()
		_ = conn.Close()
		return nil, connectLatency, handshakeLatency, decodeError(body)
	}
	if hdr.Type != MsgHelloAck {
		stop()
		_ = conn.Close()
		return nil, connectLatency, handshakeLatency, fmt.Errorf("expected HELLO_ACK, got frame 0x%02x", hdr.Type)
	}
	ack, err := decodeHelloAck(body)
	if err != nil {
		stop()
		_ = conn.Close()
		return nil, connectLatency, handshakeLatency, err
	}
	if ack.Status != ErrCodeOK {
		stop()
		_ = conn.Close()
		return nil, connectLatency, handshakeLatency, &ProtocolError{Code: ack.Status, Message: "handshake rejected"}
	}
	return &session{conn: conn, br: br, caps: ack, stop: stop}, connectLatency, handshakeLatency, nil
}

func runProbe(ctx context.Context, dial DialFunc, cfg ClientConfig, doPing, doDownload, doUpload bool) (Result, error) {
	sess, connectLatency, handshakeLatency, err := openSession(ctx, dial, cfg)
	if err != nil {
		return Result{}, err
	}
	defer sess.close()

	res := Result{
		ConnectLatency:   connectLatency,
		HandshakeLatency: handshakeLatency,
	}

	if doPing {
		stats, err := runPings(ctx, sess, cfg.PingCount)
		if err != nil {
			return res, err
		}
		res.RTT = stats
	}

	chunkSize := normalizeChunkSize(uint32(cfg.ChunkSize))
	if doDownload {
		bytes, dur, bps, err := runDownload(ctx, sess, cfg, chunkSize)
		if err != nil {
			return res, err
		}
		res.DownloadBytes = bytes
		res.DownloadDuration = dur
		res.DownloadBytesPerSec = bps
	}

	if doUpload {
		bytes, dur, bps, err := runUpload(ctx, sess, cfg, chunkSize)
		if err != nil {
			return res, err
		}
		res.UploadBytes = bytes
		res.UploadDuration = dur
		res.UploadBytesPerSec = bps
	}

	_ = writeFrame(sess.conn, MsgBye, nil)
	return res, nil
}

func runPings(ctx context.Context, sess *session, count int) (RTTStats, error) {
	if sess.caps.MaxPingCount > 0 && count > int(sess.caps.MaxPingCount) {
		count = int(sess.caps.MaxPingCount)
	}
	if count <= 0 {
		count = 1
	}
	base := time.Now()
	samples := make([]time.Duration, 0, count)
	for seq := uint32(1); seq <= uint32(count); seq++ {
		if err := ctx.Err(); err != nil {
			return RTTStats{}, err
		}
		sentAt := time.Now()
		monoNS := uint64(max(sentAt.Sub(base), 0))
		ping := encodePing(pingMsg{Seq: seq, ClientMonoNS: monoNS})
		if err := writeFrame(sess.conn, MsgPing, ping[:]); err != nil {
			return RTTStats{}, err
		}
		hdr, body, err := readControlFrame(sess.br)
		if err != nil {
			return RTTStats{}, err
		}
		rtt := time.Since(sentAt)
		if hdr.Type == MsgError {
			return RTTStats{}, decodeError(body)
		}
		if hdr.Type != MsgPong {
			return RTTStats{}, fmt.Errorf("expected PONG, got frame 0x%02x", hdr.Type)
		}
		pong, err := decodePong(body)
		if err != nil {
			return RTTStats{}, err
		}
		if pong.Seq != seq || pong.ClientMonoNS != monoNS {
			return RTTStats{}, errors.New("mismatched PONG sequence or timestamp")
		}
		samples = append(samples, rtt)
	}
	return ComputeRTTStats(samples), nil
}

func runDownload(ctx context.Context, sess *session, cfg ClientConfig, chunkSize int) (uint64, time.Duration, uint64, error) {
	reqBytes := uint64(cfg.DownloadBytes)
	if sess.caps.MaxDownloadB > 0 && reqBytes > sess.caps.MaxDownloadB {
		reqBytes = sess.caps.MaxDownloadB
	}
	reqDur := cfg.DownloadDuration
	if sess.caps.MaxDownloadMS > 0 {
		capDur := time.Duration(sess.caps.MaxDownloadMS) * time.Millisecond
		if reqDur > capDur {
			reqDur = capDur
		}
	}
	if reqBytes == 0 || reqDur <= 0 {
		return 0, 0, 0, nil
	}

	req := encodeDownloadReq(downloadReqMsg{
		MaxBytes:      reqBytes,
		MaxDurationMS: durationToMS(reqDur),
		ChunkSize:     uint32(chunkSize),
	})
	reqStart := time.Now()
	if err := writeFrame(sess.conn, MsgDownloadReq, req[:]); err != nil {
		return 0, 0, 0, err
	}

	tracker := newSteadyTracker(cfg.WarmupDuration)
	buf := make([]byte, MaxChunkSize)
	for {
		if err := ctx.Err(); err != nil {
			return 0, 0, 0, err
		}
		hdr, err := readHeader(sess.br)
		if err != nil {
			return 0, 0, 0, err
		}
		switch hdr.Type {
		case MsgDataChunk:
			if hdr.Length > MaxChunkSize {
				return 0, 0, 0, errors.New("download chunk exceeds maximum size")
			}
			if hdr.Length > 0 {
				if _, err := io.ReadFull(sess.br, buf[:hdr.Length]); err != nil {
					return 0, 0, 0, err
				}
			}
			tracker.Add(uint64(hdr.Length), time.Now())

		case MsgDownloadDone:
			endAt := time.Now()
			body, err := readControlPayload(sess.br, hdr.Length)
			if err != nil {
				return 0, 0, 0, err
			}
			done, err := decodeDownloadDone(body)
			if err != nil {
				return 0, 0, 0, err
			}
			fallback := max(endAt.Sub(reqStart), time.Duration(done.DurationNS))
			bytes, dur, bps := tracker.Throughput(endAt, fallback)
			return bytes, dur, bps, nil

		case MsgError:
			body, err := readControlPayload(sess.br, hdr.Length)
			if err != nil {
				return 0, 0, 0, err
			}
			return 0, 0, 0, decodeError(body)

		default:
			return 0, 0, 0, fmt.Errorf("unexpected frame 0x%02x during download", hdr.Type)
		}
	}
}

func runUpload(ctx context.Context, sess *session, cfg ClientConfig, chunkSize int) (uint64, time.Duration, uint64, error) {
	reqBytes := uint64(cfg.UploadBytes)
	if sess.caps.MaxUploadB > 0 && reqBytes > sess.caps.MaxUploadB {
		reqBytes = sess.caps.MaxUploadB
	}
	reqDur := cfg.UploadDuration
	if sess.caps.MaxUploadMS > 0 {
		capDur := time.Duration(sess.caps.MaxUploadMS) * time.Millisecond
		if reqDur > capDur {
			reqDur = capDur
		}
	}
	if reqBytes == 0 || reqDur <= 0 {
		return 0, 0, 0, nil
	}

	req := encodeUploadReq(uploadReqMsg{
		MaxBytes:      reqBytes,
		MaxDurationMS: durationToMS(reqDur),
		WarmupMS:      durationToMS(cfg.WarmupDuration),
		ChunkSize:     uint32(chunkSize),
	})
	if err := writeFrame(sess.conn, MsgUploadReq, req[:]); err != nil {
		return 0, 0, 0, err
	}

	hdr, body, err := readControlFrame(sess.br)
	if err != nil {
		return 0, 0, 0, err
	}
	if hdr.Type == MsgError {
		return 0, 0, 0, decodeError(body)
	}
	if hdr.Type != MsgUploadReady {
		return 0, 0, 0, fmt.Errorf("expected UPLOAD_READY, got frame 0x%02x", hdr.Type)
	}
	ready, err := decodeUploadReady(body)
	if err != nil {
		return 0, 0, 0, err
	}
	allowedBytes := ready.AllowedBytes
	allowedDur := time.Duration(ready.AllowedDurationMS) * time.Millisecond
	sendChunk := normalizeChunkSize(ready.ChunkSize)

	start := time.Now()
	var sent uint64
	offset := 0
	for ctx.Err() == nil && sent < allowedBytes && allowedDur > 0 {
		if time.Since(start) >= allowedDur {
			break
		}
		remaining := allowedBytes - sent
		toSend := sendChunk
		if remaining < uint64(toSend) {
			toSend = int(remaining)
		}
		if err := writeFrame(sess.conn, MsgDataChunk, randomPayload(offset, toSend)); err != nil {
			return 0, 0, 0, err
		}
		sent += uint64(toSend)
		offset += toSend
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, 0, err
	}
	clientDur := time.Since(start)
	endMsg := encodeUploadEnd(uploadEndMsg{
		SentBytes:  sent,
		DurationNS: uint64(max(clientDur, 0)),
	})
	if err := writeFrame(sess.conn, MsgUploadEnd, endMsg[:]); err != nil {
		return 0, 0, 0, err
	}

	hdr, body, err = readControlFrame(sess.br)
	if err != nil {
		return 0, 0, 0, err
	}
	if hdr.Type == MsgError {
		return 0, 0, 0, decodeError(body)
	}
	if hdr.Type != MsgUploadResult {
		return 0, 0, 0, fmt.Errorf("expected UPLOAD_RESULT, got frame 0x%02x", hdr.Type)
	}
	res, err := decodeUploadResult(body)
	if err != nil {
		return 0, 0, 0, err
	}
	bytes, dur, bps := computeThroughput(
		res.RecvBytes,
		time.Duration(res.TotalNS),
		res.SteadyBytes,
		time.Duration(res.SteadyNS),
		clientDur,
	)
	return bytes, dur, bps, nil
}

func readControlFrame(r io.Reader) (frameHeader, []byte, error) {
	hdr, err := readHeader(r)
	if err != nil {
		return frameHeader{}, nil, err
	}
	body, err := readControlPayload(r, hdr.Length)
	if err != nil {
		return frameHeader{}, nil, err
	}
	return hdr, body, nil
}
