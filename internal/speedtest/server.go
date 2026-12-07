package speedtest

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	DefaultServerListen              = ":9090"
	DefaultServerMaxConns            = 128
	DefaultServerMaxDownloadBytes    = ByteSize(64 << 20)
	DefaultServerMaxDownloadDuration = 15 * time.Second
	DefaultServerMaxUploadBytes      = ByteSize(64 << 20)
	DefaultServerMaxUploadDuration   = 15 * time.Second
	DefaultServerMaxPingCount        = 100
	DefaultServerIdleTimeout         = 15 * time.Second
)

// ServerConfig configures the built-in probe_server TCP speedtest listener.
type ServerConfig struct {
	Listen              string        `yaml:"listen"`
	Token               string        `yaml:"token"`
	MaxConns            int           `yaml:"max_conns"`
	MaxDownloadBytes    ByteSize      `yaml:"max_download_bytes"`
	MaxDownloadDuration time.Duration `yaml:"max_download_duration"`
	MaxUploadBytes      ByteSize      `yaml:"max_upload_bytes"`
	MaxUploadDuration   time.Duration `yaml:"max_upload_duration"`
	MaxPingCount        int           `yaml:"max_ping_count"`
	IdleTimeout         time.Duration `yaml:"idle_timeout"`
}

func DefaultServerConfig() ServerConfig {
	return ServerConfig{
		Listen:              DefaultServerListen,
		MaxConns:            DefaultServerMaxConns,
		MaxDownloadBytes:    DefaultServerMaxDownloadBytes,
		MaxDownloadDuration: DefaultServerMaxDownloadDuration,
		MaxUploadBytes:      DefaultServerMaxUploadBytes,
		MaxUploadDuration:   DefaultServerMaxUploadDuration,
		MaxPingCount:        DefaultServerMaxPingCount,
		IdleTimeout:         DefaultServerIdleTimeout,
	}
}

func (c ServerConfig) Validate() error {
	_, portStr, err := net.SplitHostPort(strings.TrimSpace(c.Listen))
	if err != nil {
		return fmt.Errorf("listen %q must be host:port: %w", c.Listen, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return fmt.Errorf("listen %q has invalid port", c.Listen)
	}
	if strings.TrimSpace(c.Token) == "" {
		return errors.New("token must be non-empty")
	}
	if c.MaxConns <= 0 {
		return errors.New("max_conns must be positive")
	}
	if c.MaxDownloadDuration < 0 {
		return errors.New("max_download_duration must be nonnegative")
	}
	if c.MaxUploadDuration < 0 {
		return errors.New("max_upload_duration must be nonnegative")
	}
	if c.MaxPingCount <= 0 || c.MaxPingCount > math.MaxUint16 {
		return fmt.Errorf("max_ping_count must be between 1 and %d", math.MaxUint16)
	}
	if c.IdleTimeout <= 0 {
		return errors.New("idle_timeout must be positive")
	}
	return nil
}

// Server serves the PSST v1 binary TCP speedtest protocol.
type Server struct {
	cfg      ServerConfig
	listener net.Listener
	sem      chan struct{}
	closeMu  sync.Mutex
	closed   bool
}

// Listen validates cfg and binds its TCP listener.
func Listen(ctx context.Context, cfg ServerConfig) (*Server, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", strings.TrimSpace(cfg.Listen))
	if err != nil {
		return nil, err
	}
	return &Server{
		cfg:      cfg,
		listener: ln,
		sem:      make(chan struct{}, cfg.MaxConns),
	}, nil
}

func (s *Server) Addr() net.Addr {
	return s.listener.Addr()
}

func (s *Server) Config() ServerConfig {
	return s.cfg
}

func (s *Server) Close() error {
	s.closeMu.Lock()
	if s.closed {
		s.closeMu.Unlock()
		return nil
	}
	s.closed = true
	s.closeMu.Unlock()
	return s.listener.Close()
}

// Serve accepts and handles speedtest sessions until ctx is canceled or a fatal accept error occurs.
func (s *Server) Serve(ctx context.Context) error {
	defer s.Close()
	stop := context.AfterFunc(ctx, func() { _ = s.Close() })
	defer stop()

	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		conn, err := s.listener.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			s.closeMu.Lock()
			closed := s.closed
			s.closeMu.Unlock()
			if closed {
				return nil
			}
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				continue
			}
			return err
		}

		select {
		case s.sem <- struct{}{}:
			wg.Go(func() {
				defer func() { <-s.sem }()
				s.handleConn(ctx, conn)
			})
		default:
			wg.Go(func() {
				defer conn.Close()
				_ = conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
				_ = writeFrame(conn, MsgError, encodeError(ErrCodeServerBusy, "server connection limit reached"))
			})
		}
	}
}

func (s *Server) sessionDuration() time.Duration {
	d := s.cfg.MaxDownloadDuration + s.cfg.MaxUploadDuration + 2*s.cfg.IdleTimeout + 10*time.Second
	if d < 30*time.Second {
		d = 30 * time.Second
	}
	return d
}

func (s *Server) stepDeadline(sessionEnd time.Time) time.Time {
	d := time.Now().Add(s.cfg.IdleTimeout)
	if d.After(sessionEnd) {
		return sessionEnd
	}
	return d
}

func (s *Server) handleConn(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	setTCPNoDelay(conn)
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	remote := conn.RemoteAddr()
	sessionStart := time.Now()
	sessionEnd := sessionStart.Add(s.sessionDuration())
	br := bufio.NewReaderSize(conn, 64*1024)

	if err := conn.SetDeadline(s.stepDeadline(sessionEnd)); err != nil {
		return
	}
	hdr, err := readHeader(br)
	if err != nil {
		return
	}
	if hdr.Type != MsgHello {
		_ = writeFrame(conn, MsgError, encodeError(ErrCodeBadProtocol, "expected HELLO frame"))
		return
	}
	payload, err := readControlPayload(br, hdr.Length)
	if err != nil {
		_ = writeFrame(conn, MsgError, encodeError(ErrCodeBadProtocol, "invalid HELLO payload"))
		return
	}
	hello, err := decodeHello(payload)
	if err != nil {
		_ = writeFrame(conn, MsgError, encodeError(ErrCodeBadProtocol, err.Error()))
		return
	}
	if hello.Version != ProtocolVersion {
		_ = writeFrame(conn, MsgError, encodeError(ErrCodeUnsupportedVersion, fmt.Sprintf("unsupported protocol version %d", hello.Version)))
		return
	}
	if !verifyAuthTag(s.cfg.Token, hello.Nonce, hello.AuthTag) {
		slog.Debug("probe_server auth rejected", "remote", remote)
		_ = writeFrame(conn, MsgError, encodeError(ErrCodeUnauthorized, "authentication failed"))
		return
	}

	ack := encodeHelloAck(helloAckMsg{
		Version:       ProtocolVersion,
		Status:        ErrCodeOK,
		MaxDownloadB:  uint64(s.cfg.MaxDownloadBytes),
		MaxDownloadMS: durationToMS(s.cfg.MaxDownloadDuration),
		MaxUploadB:    uint64(s.cfg.MaxUploadBytes),
		MaxUploadMS:   durationToMS(s.cfg.MaxUploadDuration),
		MaxPingCount:  uint16(s.cfg.MaxPingCount),
	})
	if err := writeFrame(conn, MsgHelloAck, ack[:]); err != nil {
		return
	}

	var pings int
	var downloadBytes, uploadBytes uint64
	var uploadBuf []byte

	for ctx.Err() == nil {
		if err := conn.SetDeadline(s.stepDeadline(sessionEnd)); err != nil {
			return
		}
		hdr, err := readHeader(br)
		if err != nil {
			if !errors.Is(err, io.EOF) && ctx.Err() == nil {
				slog.Debug("probe_server read ended", "remote", remote, "error", err)
			}
			return
		}
		switch hdr.Type {
		case MsgPing:
			recvAt := time.Now()
			body, err := readControlPayload(br, hdr.Length)
			if err != nil {
				_ = writeFrame(conn, MsgError, encodeError(ErrCodeBadProtocol, "invalid PING payload"))
				return
			}
			ping, err := decodePing(body)
			if err != nil {
				_ = writeFrame(conn, MsgError, encodeError(ErrCodeBadProtocol, err.Error()))
				return
			}
			pings++
			if pings > s.cfg.MaxPingCount {
				_ = writeFrame(conn, MsgError, encodeError(ErrCodeInvalidRequest, "ping count exceeds server limit"))
				return
			}
			pong := encodePong(pongMsg{
				Seq:          ping.Seq,
				ClientMonoNS: ping.ClientMonoNS,
				ServerProcNS: uint64(max(time.Since(recvAt), 0)),
			})
			if err := writeFrame(conn, MsgPong, pong[:]); err != nil {
				return
			}

		case MsgDownloadReq:
			body, err := readControlPayload(br, hdr.Length)
			if err != nil {
				_ = writeFrame(conn, MsgError, encodeError(ErrCodeBadProtocol, "invalid DOWNLOAD_REQ payload"))
				return
			}
			req, err := decodeDownloadReq(body)
			if err != nil {
				_ = writeFrame(conn, MsgError, encodeError(ErrCodeBadProtocol, err.Error()))
				return
			}
			sent, err := s.handleDownload(ctx, conn, sessionEnd, req)
			if err != nil {
				return
			}
			downloadBytes += sent

		case MsgUploadReq:
			body, err := readControlPayload(br, hdr.Length)
			if err != nil {
				_ = writeFrame(conn, MsgError, encodeError(ErrCodeBadProtocol, "invalid UPLOAD_REQ payload"))
				return
			}
			req, err := decodeUploadReq(body)
			if err != nil {
				_ = writeFrame(conn, MsgError, encodeError(ErrCodeBadProtocol, err.Error()))
				return
			}
			if uploadBuf == nil {
				uploadBuf = make([]byte, MaxChunkSize)
			}
			recv, err := s.handleUpload(ctx, conn, br, sessionEnd, req, uploadBuf)
			if err != nil {
				return
			}
			uploadBytes += recv

		case MsgBye:
			if hdr.Length > 0 {
				_, _ = readControlPayload(br, hdr.Length)
			}
			slog.Debug("probe_server session completed",
				"remote", remote,
				"pings", pings,
				"download_bytes", downloadBytes,
				"upload_bytes", uploadBytes,
				"duration", time.Since(sessionStart))
			return

		default:
			_ = writeFrame(conn, MsgError, encodeError(ErrCodeBadProtocol, fmt.Sprintf("unexpected frame type 0x%02x", hdr.Type)))
			return
		}
	}
}

func (s *Server) handleDownload(ctx context.Context, conn net.Conn, sessionEnd time.Time, req downloadReqMsg) (uint64, error) {
	maxBytes := min(req.MaxBytes, uint64(s.cfg.MaxDownloadBytes))
	maxDur := min(time.Duration(req.MaxDurationMS)*time.Millisecond, s.cfg.MaxDownloadDuration)
	chunkSize := normalizeChunkSize(req.ChunkSize)

	start := time.Now()
	var sent uint64
	offset := 0
	for ctx.Err() == nil && sent < maxBytes && maxDur > 0 {
		elapsed := time.Since(start)
		if elapsed >= maxDur {
			break
		}
		remaining := maxBytes - sent
		toSend := chunkSize
		if remaining < uint64(toSend) {
			toSend = int(remaining)
		}
		if err := conn.SetWriteDeadline(s.stepDeadline(sessionEnd)); err != nil {
			return sent, err
		}
		if err := writeFrame(conn, MsgDataChunk, randomPayload(offset, toSend)); err != nil {
			return sent, err
		}
		sent += uint64(toSend)
		offset += toSend
	}
	if ctx.Err() != nil {
		return sent, ctx.Err()
	}
	done := encodeDownloadDone(downloadDoneMsg{
		SentBytes:  sent,
		DurationNS: uint64(max(time.Since(start), 0)),
	})
	if err := conn.SetWriteDeadline(s.stepDeadline(sessionEnd)); err != nil {
		return sent, err
	}
	if err := writeFrame(conn, MsgDownloadDone, done[:]); err != nil {
		return sent, err
	}
	return sent, nil
}

func (s *Server) handleUpload(ctx context.Context, conn net.Conn, br *bufio.Reader, sessionEnd time.Time, req uploadReqMsg, buf []byte) (uint64, error) {
	allowedBytes := min(req.MaxBytes, uint64(s.cfg.MaxUploadBytes))
	allowedDur := min(time.Duration(req.MaxDurationMS)*time.Millisecond, s.cfg.MaxUploadDuration)
	chunkSize := normalizeChunkSize(req.ChunkSize)
	warmup := time.Duration(req.WarmupMS) * time.Millisecond

	ready := encodeUploadReady(uploadReadyMsg{
		AllowedBytes:      allowedBytes,
		AllowedDurationMS: durationToMS(allowedDur),
		ChunkSize:         uint32(chunkSize),
	})
	if err := conn.SetWriteDeadline(s.stepDeadline(sessionEnd)); err != nil {
		return 0, err
	}
	if err := writeFrame(conn, MsgUploadReady, ready[:]); err != nil {
		return 0, err
	}

	tracker := newSteadyTracker(warmup)
	hardLimit := allowedBytes + uint64(MaxChunkSize)
	var totalRecv uint64

	for ctx.Err() == nil {
		if err := conn.SetReadDeadline(s.stepDeadline(sessionEnd)); err != nil {
			return totalRecv, err
		}
		hdr, err := readHeader(br)
		if err != nil {
			return totalRecv, err
		}
		switch hdr.Type {
		case MsgDataChunk:
			if hdr.Length > MaxChunkSize {
				_ = writeFrame(conn, MsgError, encodeError(ErrCodeBadProtocol, "upload chunk exceeds maximum size"))
				return totalRecv, errors.New("upload chunk exceeds maximum size")
			}
			if hdr.Length > 0 {
				if _, err := io.ReadFull(br, buf[:hdr.Length]); err != nil {
					return totalRecv, err
				}
			}
			totalRecv += uint64(hdr.Length)
			if totalRecv > hardLimit {
				_ = writeFrame(conn, MsgError, encodeError(ErrCodeInvalidRequest, "upload exceeds server byte limit"))
				return totalRecv, errors.New("upload exceeds server byte limit")
			}
			tracker.Add(uint64(hdr.Length), time.Now())

		case MsgUploadEnd:
			endAt := time.Now()
			body, err := readControlPayload(br, hdr.Length)
			if err != nil {
				_ = writeFrame(conn, MsgError, encodeError(ErrCodeBadProtocol, "invalid UPLOAD_END payload"))
				return totalRecv, err
			}
			if _, err := decodeUploadEnd(body); err != nil {
				_ = writeFrame(conn, MsgError, encodeError(ErrCodeBadProtocol, err.Error()))
				return totalRecv, err
			}
			recvBytes, totalDur, steadyBytes, steadyDur := tracker.RawStats(endAt)
			res := encodeUploadResult(uploadResultMsg{
				RecvBytes:   recvBytes,
				TotalNS:     uint64(max(totalDur, 0)),
				SteadyBytes: steadyBytes,
				SteadyNS:    uint64(max(steadyDur, 0)),
			})
			if err := conn.SetWriteDeadline(s.stepDeadline(sessionEnd)); err != nil {
				return totalRecv, err
			}
			if err := writeFrame(conn, MsgUploadResult, res[:]); err != nil {
				return totalRecv, err
			}
			return recvBytes, nil

		default:
			_ = writeFrame(conn, MsgError, encodeError(ErrCodeBadProtocol, fmt.Sprintf("unexpected frame type 0x%02x during upload", hdr.Type)))
			return totalRecv, fmt.Errorf("unexpected frame type 0x%02x during upload", hdr.Type)
		}
	}
	return totalRecv, ctx.Err()
}

func durationToMS(d time.Duration) uint32 {
	if d <= 0 {
		return 0
	}
	ms := d.Milliseconds()
	if ms > math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(ms)
}
