// Pure Native Zero-Copy Binary PQ ZAP transport (0x82 OpRequest / 0x83
// OpResponse / 0x84 StreamFrame over lux.network/zap + Strict Pure-PQ mTLS 1.3
// ML-KEM-1024 + FIPS 204 ML-DSA, NextProtos nil).
//
// Wire framing matches hanzoai/cloud/sdk/zt/zap_transport.go, hanzoai/gateway,
// hanzoai/base, hanzoai/ingress, and hanzoai/sql contrib/zap_fdw:
//   - 4-byte Big-Endian frame length followed by a lux.network/zap frame
//   - 0x82 OpRequest  (root slotSize=64: OpID@16, Headers@48, Payload@56)
//   - 0x83 OpResponse (root slotSize=24: Status@0, EdgeFlags@4, Headers@8, Payload@16)
//   - 0x84 StreamFrame (root slotSize=32: Seq@0, Flags@8, StreamID@16, Data@24)
//   - Legacy ZAP-HTTP/1.0 schemes (zap-http*://, zap+http*://, zaphttp*://),
//     non-empty ALPN (NextProtos must be nil), and classical/hybrid TLS curves
//     (including P-256) or non-ML-DSA certificates fail closed.
package db

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	zaplib "lux.network/zap"
)

const (
	// Pure Native Binary ZAP opcodes (carried in header Flags >> 8).
	ZapMsgOpRequest   uint16 = 0x82
	ZapMsgOpResponse  uint16 = 0x83
	ZapMsgStreamFrame uint16 = 0x84

	// Streaming flags on 0x83 OpResponse and 0x84 StreamFrame.
	ZapEdgeFlagStreaming uint32 = 1 << 2
	ZapStreamFlagEnd     uint32 = 1 << 1

	// ZapMaxFrameSize bounds any single wire frame (64 MiB).
	ZapMaxFrameSize uint32 = 64 << 20

	zapReadBufSize = 16 << 10
	zapMaxIdleConn = 16

	zapOpReqOpID     = 16
	zapOpReqHeaders  = 48
	zapOpReqPayload  = 56
	zapOpReqSlotSize = 64

	zapOpRespStatus    = 0
	zapOpRespEdgeFlags = 4
	zapOpRespHeaders   = 8
	zapOpRespPayload   = 16
	zapOpRespSlotSize  = 24

	zapSFSeq      = 0
	zapSFFlags    = 8
	zapSFStreamID = 16
	zapSFData     = 24
	zapSFSlotSize = 32
)

// ZapHeaderPair is one key/value header encoded inside a binary ZAP frame.
type ZapHeaderPair struct {
	Key   string
	Value string
}

// --- Pure Native Binary ZAP wire codec (0x82 / 0x83 / 0x84) ---

// WriteNativeZAPFrame writes a 4-byte Big-Endian length prefix followed by frame.
func WriteNativeZAPFrame(w io.Writer, frame []byte) error {
	if len(frame) == 0 || uint32(len(frame)) > ZapMaxFrameSize {
		return fmt.Errorf("db: zap: invalid frame size %d", len(frame))
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(frame)))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	_, err := w.Write(frame)
	return err
}

// ReadNativeZAPFrame reads one 4-byte Big-Endian length-prefixed binary ZAP frame.
func ReadNativeZAPFrame(r *bufio.Reader) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 || n > ZapMaxFrameSize {
		return nil, fmt.Errorf("db: zap: invalid frame size %d", n)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

func encodeZapHeaders(headers []ZapHeaderPair) []byte {
	if len(headers) == 0 {
		return nil
	}
	count := len(headers)
	if count > 0xFFFF {
		count = 0xFFFF
	}
	dst := make([]byte, 0, 2+count*32)
	dst = binary.LittleEndian.AppendUint16(dst, uint16(count))
	for i := 0; i < count; i++ {
		k, v := headers[i].Key, headers[i].Value
		if len(k) > 0xFFFF {
			k = k[:0xFFFF]
		}
		if len(v) > 0xFFFF {
			v = v[:0xFFFF]
		}
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(k)))
		dst = append(dst, k...)
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(v)))
		dst = append(dst, v...)
	}
	return dst
}

func decodeZapHeaders(src []byte) ([]ZapHeaderPair, error) {
	if len(src) == 0 {
		return nil, nil
	}
	if len(src) < 2 {
		return nil, errors.New("db: zap: truncated binary headers")
	}
	count := int(binary.LittleEndian.Uint16(src[:2]))
	off := 2
	out := make([]ZapHeaderPair, 0, count)
	for i := 0; i < count; i++ {
		if off+2 > len(src) {
			return nil, errors.New("db: zap: truncated header key length")
		}
		kl := int(binary.LittleEndian.Uint16(src[off : off+2]))
		off += 2
		if off+kl+2 > len(src) {
			return nil, errors.New("db: zap: truncated header key")
		}
		k := string(src[off : off+kl])
		off += kl
		vl := int(binary.LittleEndian.Uint16(src[off : off+2]))
		off += 2
		if off+vl > len(src) {
			return nil, errors.New("db: zap: truncated header value")
		}
		v := string(src[off : off+vl])
		off += vl
		out = append(out, ZapHeaderPair{Key: k, Value: v})
	}
	return out, nil
}

// EncodeNativeOpRequest encodes an 0x82 OpRequest binary ZAP frame.
func EncodeNativeOpRequest(opID string, hdrs []ZapHeaderPair, payload []byte) []byte {
	hdrBytes := encodeZapHeaders(hdrs)
	b := zaplib.NewBuilder(zapOpReqSlotSize + len(opID) + len(hdrBytes) + len(payload) + 64)
	ob := b.StartObject(zapOpReqSlotSize)
	ob.SetText(zapOpReqOpID, opID)
	if len(hdrBytes) > 0 {
		ob.SetBytes(zapOpReqHeaders, hdrBytes)
	}
	if len(payload) > 0 {
		ob.SetBytes(zapOpReqPayload, payload)
	}
	ob.FinishAsRoot()
	return b.FinishWithFlags(ZapMsgOpRequest << 8)
}

// DecodeNativeOpRequest decodes an 0x82 OpRequest binary ZAP frame.
func DecodeNativeOpRequest(raw []byte) (opID string, hdrs []ZapHeaderPair, payload []byte, err error) {
	msg, err := zaplib.Parse(raw)
	if err != nil {
		return "", nil, nil, err
	}
	if mt := msg.Flags() >> 8; mt != ZapMsgOpRequest {
		return "", nil, nil, fmt.Errorf("db: zap: unexpected message type 0x%02x, want 0x%02x", mt, ZapMsgOpRequest)
	}
	root := msg.Root()
	hdrs, err = decodeZapHeaders(root.Bytes(zapOpReqHeaders))
	if err != nil {
		return "", nil, nil, err
	}
	return root.Text(zapOpReqOpID), hdrs, append([]byte(nil), root.Bytes(zapOpReqPayload)...), nil
}

// EncodeNativeOpResponse encodes a non-streaming 0x83 OpResponse binary ZAP frame.
func EncodeNativeOpResponse(status uint32, hdrs []ZapHeaderPair, payload []byte) []byte {
	return EncodeNativeOpResponseWithFlags(status, 0, hdrs, payload)
}

// EncodeNativeOpResponseWithFlags encodes an 0x83 OpResponse binary ZAP frame
// with explicit edgeFlags (e.g. ZapEdgeFlagStreaming).
func EncodeNativeOpResponseWithFlags(status uint32, edgeFlags uint32, hdrs []ZapHeaderPair, payload []byte) []byte {
	if status == 0 {
		status = http.StatusOK
	}
	hdrBytes := encodeZapHeaders(hdrs)
	b := zaplib.NewBuilder(zapOpRespSlotSize + len(hdrBytes) + len(payload) + 64)
	ob := b.StartObject(zapOpRespSlotSize)
	ob.SetUint32(zapOpRespStatus, status)
	ob.SetUint32(zapOpRespEdgeFlags, edgeFlags)
	if len(hdrBytes) > 0 {
		ob.SetBytes(zapOpRespHeaders, hdrBytes)
	}
	if len(payload) > 0 {
		ob.SetBytes(zapOpRespPayload, payload)
	}
	ob.FinishAsRoot()
	return b.FinishWithFlags(ZapMsgOpResponse << 8)
}

// DecodeNativeOpResponse decodes an 0x83 OpResponse binary ZAP frame.
func DecodeNativeOpResponse(raw []byte) (status uint32, edgeFlags uint32, hdrs []ZapHeaderPair, payload []byte, err error) {
	msg, err := zaplib.Parse(raw)
	if err != nil {
		return 0, 0, nil, nil, err
	}
	if mt := msg.Flags() >> 8; mt != ZapMsgOpResponse {
		return 0, 0, nil, nil, fmt.Errorf("db: zap: unexpected message type 0x%02x, want 0x%02x", mt, ZapMsgOpResponse)
	}
	root := msg.Root()
	hdrs, err = decodeZapHeaders(root.Bytes(zapOpRespHeaders))
	if err != nil {
		return 0, 0, nil, nil, err
	}
	status = root.Uint32(zapOpRespStatus)
	if status == 0 {
		status = http.StatusOK
	}
	return status, root.Uint32(zapOpRespEdgeFlags), hdrs, append([]byte(nil), root.Bytes(zapOpRespPayload)...), nil
}

// EncodeNativeStreamFrame encodes an 0x84 StreamFrame binary ZAP chunk.
func EncodeNativeStreamFrame(seq uint64, flags uint32, streamID string, data []byte) []byte {
	b := zaplib.NewBuilder(zapSFSlotSize + len(streamID) + len(data) + 64)
	ob := b.StartObject(zapSFSlotSize)
	ob.SetUint64(zapSFSeq, seq)
	ob.SetUint32(zapSFFlags, flags)
	if streamID != "" {
		ob.SetText(zapSFStreamID, streamID)
	}
	if len(data) > 0 {
		ob.SetBytes(zapSFData, data)
	}
	ob.FinishAsRoot()
	return b.FinishWithFlags(ZapMsgStreamFrame << 8)
}

// DecodeNativeStreamFrame decodes an 0x84 StreamFrame binary ZAP chunk.
func DecodeNativeStreamFrame(raw []byte) (flags uint32, data []byte, err error) {
	msg, err := zaplib.Parse(raw)
	if err != nil {
		return 0, nil, err
	}
	if mt := msg.Flags() >> 8; mt != ZapMsgStreamFrame {
		return 0, nil, fmt.Errorf("db: zap: unexpected message type 0x%02x, want 0x%02x", mt, ZapMsgStreamFrame)
	}
	root := msg.Root()
	return root.Uint32(zapSFFlags), append([]byte(nil), root.Bytes(zapSFData)...), nil
}

// --- Connection-pooled / tx-pinned Pure Native Binary PQ ZAP transport ---

type zapPooledConn struct {
	conn net.Conn
	br   *bufio.Reader
}

type zapTransport struct {
	network    string
	addr       string
	hostHeader string
	timeout    time.Duration
	pinned     bool

	mu         sync.Mutex
	dialCtx    func(ctx context.Context, network, addr string) (net.Conn, error)
	closed     bool
	idle       []*zapPooledConn
	pinnedConn *zapPooledConn
	pinnedDead bool
}

func newZapTransportWithDialer(network, addr string, dialCtx func(ctx context.Context, network, addr string) (net.Conn, error), timeout time.Duration, pinned bool) *zapTransport {
	if network == "" {
		network = "tcp"
	}
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	if dialCtx == nil {
		dialCtx = dialer(nil)
	}
	return &zapTransport{
		network:    network,
		addr:       addr,
		hostHeader: addr,
		dialCtx:    dialCtx,
		timeout:    timeout,
		pinned:     pinned,
	}
}

func (t *zapTransport) SetDialContext(fn func(ctx context.Context, network, addr string) (net.Conn, error)) {
	t.mu.Lock()
	t.dialCtx = fn
	t.mu.Unlock()
}

func (t *zapTransport) newPinned(timeout time.Duration) *zapTransport {
	t.mu.Lock()
	fn := t.dialCtx
	t.mu.Unlock()
	if timeout <= 0 {
		timeout = t.timeout
	}
	return newZapTransportWithDialer(t.network, t.addr, fn, timeout, true)
}

func (t *zapTransport) dialConn(ctx context.Context) (*zapPooledConn, error) {
	t.mu.Lock()
	fn := t.dialCtx
	t.mu.Unlock()

	var (
		conn net.Conn
		err  error
	)
	if fn != nil {
		conn, err = fn(ctx, t.network, t.addr)
		if err != nil {
			return nil, err
		}
	} else {
		d := &net.Dialer{Timeout: t.timeout}
		conn, err = d.DialContext(ctx, t.network, t.addr)
		if err != nil {
			return nil, unsent{err}
		}
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	return &zapPooledConn{
		conn: conn,
		br:   bufio.NewReaderSize(conn, zapReadBufSize),
	}, nil
}

func (t *zapTransport) acquire(ctx context.Context) (*zapPooledConn, error) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil, net.ErrClosed
	}
	if t.pinned {
		if t.pinnedDead {
			t.mu.Unlock()
			return nil, net.ErrClosed
		}
		if t.pinnedConn != nil {
			pc := t.pinnedConn
			t.pinnedConn = nil
			t.mu.Unlock()
			return pc, nil
		}
		t.mu.Unlock()
		return t.dialConn(ctx)
	}
	if n := len(t.idle); n > 0 {
		pc := t.idle[n-1]
		t.idle = t.idle[:n-1]
		t.mu.Unlock()
		return pc, nil
	}
	t.mu.Unlock()
	return t.dialConn(ctx)
}

func (t *zapTransport) release(pc *zapPooledConn, ok bool) {
	if pc == nil {
		return
	}
	if !ok {
		_ = pc.conn.Close()
		if t.pinned {
			t.mu.Lock()
			t.pinnedDead = true
			t.mu.Unlock()
		}
		return
	}
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		_ = pc.conn.Close()
		return
	}
	if t.pinned {
		t.pinnedConn = pc
		t.mu.Unlock()
		return
	}
	if len(t.idle) < zapMaxIdleConn {
		t.idle = append(t.idle, pc)
		t.mu.Unlock()
		return
	}
	t.mu.Unlock()
	_ = pc.conn.Close()
}

// DoContext sends one 0x82 OpRequest (POST path, JSON payload) and reads the
// 0x83 OpResponse (and any trailing 0x84 StreamFrames when streaming).
func (t *zapTransport) DoContext(ctx context.Context, path string, body []byte) (uint32, []byte, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	pc, err := t.acquire(ctx)
	if err != nil {
		return 0, nil, err
	}

	var canceled atomic.Bool
	stop := context.AfterFunc(ctx, func() {
		canceled.Store(true)
		_ = pc.conn.SetDeadline(time.Now())
	})

	dl, hasDL := ctx.Deadline()
	if !hasDL && t.timeout > 0 {
		dl = time.Now().Add(t.timeout)
		hasDL = true
	}
	if hasDL {
		_ = pc.conn.SetDeadline(dl)
	}

	reqFrame := EncodeNativeOpRequest("POST "+path, []ZapHeaderPair{
		{Key: "Host", Value: t.hostHeader},
		{Key: "Content-Type", Value: "application/json"},
	}, body)

	if err := WriteNativeZAPFrame(pc.conn, reqFrame); err != nil {
		stop()
		t.release(pc, false)
		if ctx.Err() != nil {
			return 0, nil, ctx.Err()
		}
		return 0, nil, err
	}

	respRaw, err := ReadNativeZAPFrame(pc.br)
	if err != nil {
		stop()
		t.release(pc, false)
		if ctx.Err() != nil {
			return 0, nil, ctx.Err()
		}
		return 0, nil, err
	}

	status, edgeFlags, _, payload, err := DecodeNativeOpResponse(respRaw)
	if err != nil {
		stop()
		t.release(pc, false)
		return 0, nil, err
	}

	var out []byte
	if edgeFlags&ZapEdgeFlagStreaming != 0 {
		var buf bytes.Buffer
		if len(payload) > 0 {
			buf.Write(payload)
		}
		for {
			chunkRaw, rerr := ReadNativeZAPFrame(pc.br)
			if rerr != nil {
				stop()
				t.release(pc, false)
				if ctx.Err() != nil {
					return 0, nil, ctx.Err()
				}
				return 0, nil, rerr
			}
			flags, data, serr := DecodeNativeStreamFrame(chunkRaw)
			if serr != nil {
				stop()
				t.release(pc, false)
				return 0, nil, serr
			}
			if len(data) > 0 {
				buf.Write(data)
			}
			if flags&ZapStreamFlagEnd != 0 {
				break
			}
		}
		out = buf.Bytes()
	} else {
		out = payload
	}

	clean := stop() && !canceled.Load()
	if clean {
		_ = pc.conn.SetDeadline(time.Time{})
	}
	t.release(pc, clean)
	return status, out, nil
}

// CloseIdleConnections drops every idle pooled connection (and any pinned tx conn).
func (t *zapTransport) CloseIdleConnections() {
	t.mu.Lock()
	idle := t.idle
	t.idle = nil
	pinned := t.pinnedConn
	t.pinnedConn = nil
	t.mu.Unlock()

	for _, pc := range idle {
		_ = pc.conn.Close()
	}
	if pinned != nil {
		_ = pinned.conn.Close()
	}
}

// Close shuts down the transport and closes all idle/pinned connections.
func (t *zapTransport) Close() error {
	t.mu.Lock()
	t.closed = true
	idle := t.idle
	t.idle = nil
	pinned := t.pinnedConn
	t.pinnedConn = nil
	t.mu.Unlock()

	for _, pc := range idle {
		_ = pc.conn.Close()
	}
	if pinned != nil {
		_ = pinned.conn.Close()
	}
	return nil
}
