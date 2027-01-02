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

	// Legacy ZAP-HTTP binary frame opcodes (zap-proto.io/http v0.3.x, used by
	// live sql:19.0.3 over the exact same Pure-PQ mTLS 1.3 transport). Auto-
	// negotiated per transport when a peer answers 0x02 instead of 0x83 so
	// cloud and sql can roll independently with zero downtime.
	zapMsgCompatV1Request      uint16 = 0x01
	zapMsgCompatV1Response     uint16 = 0x02
	zapMsgCompatV1ResponseHead uint16 = 0x03
	zapMsgCompatV1Data         uint16 = 0x04
	zapMsgCompatV1End          uint16 = 0x05

	// Streaming flags on 0x83 OpResponse and 0x84 StreamFrame.
	ZapEdgeFlagStreaming uint32 = 1 << 2
	ZapStreamFlagEnd     uint32 = 1 << 1

	// ZapMaxFrameSize bounds any single wire frame (64 MiB).
	ZapMaxFrameSize uint32 = 64 << 20

	zapReadBufSize  = 16 << 10
	zapMaxIdleConn  = 64
	zapFramePoolMax = 64 << 10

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

	compatReqMethod   = 0
	compatReqTarget   = 8
	compatReqProto    = 16
	compatReqHeaders  = 24
	compatReqBody     = 32
	compatReqSlotSize = 48

	compatRespStatus   = 0
	compatRespBody     = 32
	compatRespSlotSize = 48
)

// ZapHeaderPair is one key/value header encoded inside a binary ZAP frame.
type ZapHeaderPair struct {
	Key   string
	Value string
}

var zapFramePool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 4096)
		return &b
	},
}

func getZapFrameBuf(n int) ([]byte, *[]byte) {
	if n > zapFramePoolMax {
		return make([]byte, n), nil
	}
	bp := zapFramePool.Get().(*[]byte)
	buf := *bp
	if cap(buf) < n {
		buf = make([]byte, n)
	} else {
		buf = buf[:n]
	}
	*bp = buf
	return buf, bp
}

func putZapFrameBuf(bp *[]byte) {
	if bp == nil || cap(*bp) > zapFramePoolMax {
		return
	}
	*bp = (*bp)[:0]
	zapFramePool.Put(bp)
}

// --- Pure Native Binary ZAP wire codec (0x82 / 0x83 / 0x84) ---

// WriteNativeZAPFrame writes a 4-byte Big-Endian length prefix followed by frame.
// Frames up to 64 KiB are coalesced into a single pooled write to avoid a second
// syscall and second TLS record per RPC.
func WriteNativeZAPFrame(w io.Writer, frame []byte) error {
	if len(frame) == 0 || uint32(len(frame)) > ZapMaxFrameSize {
		return fmt.Errorf("db: zap: invalid frame size %d", len(frame))
	}
	total := 4 + len(frame)
	if total <= zapFramePoolMax {
		buf, bp := getZapFrameBuf(total)
		binary.BigEndian.PutUint32(buf[:4], uint32(len(frame)))
		copy(buf[4:], frame)
		_, err := w.Write(buf)
		putZapFrameBuf(bp)
		return err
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

func readNativeZAPFramePooled(r *bufio.Reader) ([]byte, *[]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 || n > ZapMaxFrameSize {
		return nil, nil, fmt.Errorf("db: zap: invalid frame size %d", n)
	}
	buf, bp := getZapFrameBuf(int(n))
	if _, err := io.ReadFull(r, buf); err != nil {
		putZapFrameBuf(bp)
		return nil, nil, err
	}
	return buf, bp, nil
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
	return encodeNativeOpRequestPreEncoded(opID, encodeZapHeaders(hdrs), payload)
}

func encodeNativeOpRequestPreEncoded(opID string, hdrBytes, payload []byte) []byte {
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

func zapPostOpID(path string) string {
	switch path {
	case "/query":
		return "POST /query"
	case "/exec":
		return "POST /exec"
	case "/get":
		return "POST /get"
	case "/set":
		return "POST /set"
	case "/cmd":
		return "POST /cmd"
	case "/find":
		return "POST /find"
	case "/insert":
		return "POST /insert"
	case "/update":
		return "POST /update"
	case "/begin":
		return "POST /begin"
	case "/commit":
		return "POST /commit"
	case "/rollback":
		return "POST /rollback"
	case "/control":
		return "POST /control"
	default:
		return "POST " + path
	}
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

// --- Rolling-upgrade compatibility codec for 0x01/0x02 peers (sql:19.0.3) ---

func encodeCompatV1Headers(headers []ZapHeaderPair) []byte {
	if len(headers) == 0 {
		return nil
	}
	dst := make([]byte, 0, 4+len(headers)*32)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(headers)))
	for _, h := range headers {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(h.Key)))
		dst = append(dst, h.Key...)
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(h.Value)))
		dst = append(dst, h.Value...)
	}
	return dst
}

// EncodeCompatV1Request encodes a zap-proto.io/http 0x01 FrameRequest binary
// ZAP frame for rolling-upgrade interop with live sql:19.0.3 peers.
func EncodeCompatV1Request(path string, hdrs []ZapHeaderPair, payload []byte) []byte {
	return encodeCompatV1RequestPreEncoded(path, encodeCompatV1Headers(hdrs), payload)
}

func encodeCompatV1RequestPreEncoded(path string, hdrBytes, payload []byte) []byte {
	b := zaplib.NewBuilder(compatReqSlotSize + 16 + len(path) + len(hdrBytes) + len(payload) + 64)
	ob := b.StartObject(compatReqSlotSize)
	ob.SetText(compatReqMethod, http.MethodPost)
	ob.SetText(compatReqTarget, path)
	ob.SetText(compatReqProto, "ZAP-HTTP/1.0")
	if len(hdrBytes) > 0 {
		ob.SetBytes(compatReqHeaders, hdrBytes)
	}
	if len(payload) > 0 {
		ob.SetBytes(compatReqBody, payload)
	}
	ob.FinishAsRoot()
	frame := b.FinishWithFlags(zapMsgCompatV1Request << 8)
	// Emit ZAP wire version 1 on legacy 0x01 compat frames so both older
	// zap-proto.io/http servers (v1-only) and newer ones (v1+v2) accept it.
	if len(frame) >= 6 {
		binary.LittleEndian.PutUint16(frame[4:6], 1)
	}
	return frame
}

// DecodeCompatV1Response decodes a zap-proto.io/http 0x02 FrameResponse or
// 0x03 FrameResponseHead binary ZAP frame.
func DecodeCompatV1Response(raw []byte) (status uint32, isHead bool, payload []byte, err error) {
	msg, err := zaplib.Parse(raw)
	if err != nil {
		return 0, false, nil, err
	}
	mt := msg.Flags() >> 8
	if mt != zapMsgCompatV1Response && mt != zapMsgCompatV1ResponseHead {
		return 0, false, nil, fmt.Errorf("db: zap: unexpected message type 0x%02x, want 0x%02x", mt, zapMsgCompatV1Response)
	}
	root := msg.Root()
	status = uint32(root.Uint16(compatRespStatus))
	if status == 0 {
		status = http.StatusOK
	}
	if mt == zapMsgCompatV1ResponseHead {
		return status, true, nil, nil
	}
	return status, false, append([]byte(nil), root.Bytes(compatRespBody)...), nil
}

// --- Connection-pooled / tx-pinned Pure Native Binary PQ ZAP transport ---

type zapPooledConn struct {
	conn net.Conn
	br   *bufio.Reader
}

type zapTransport struct {
	network        string
	addr           string
	hostHeader     string
	nativeHdrBytes []byte
	compatHdrBytes []byte
	timeout        time.Duration
	pinned         bool
	parent         *zapTransport
	compatV1       atomic.Bool
	pinnedUsed     atomic.Bool

	mu         sync.Mutex
	dialCtx    func(ctx context.Context, network, addr string) (net.Conn, error)
	closed     bool
	idle       []*zapPooledConn
	pinnedConn *zapPooledConn
	pinnedDead bool
}

func (t *zapTransport) setCompatV1(v bool) {
	t.compatV1.Store(v)
	if t.parent != nil {
		t.parent.compatV1.Store(v)
	}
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
	defaultHdrs := []ZapHeaderPair{
		{Key: "Host", Value: addr},
		{Key: "Content-Type", Value: "application/json"},
	}
	return &zapTransport{
		network:        network,
		addr:           addr,
		hostHeader:     addr,
		nativeHdrBytes: encodeZapHeaders(defaultHdrs),
		compatHdrBytes: encodeCompatV1Headers(defaultHdrs),
		dialCtx:        dialCtx,
		timeout:        timeout,
		pinned:         pinned,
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
	pt := newZapTransportWithDialer(t.network, t.addr, fn, timeout, true)
	pt.parent = t
	pt.compatV1.Store(t.compatV1.Load())
	return pt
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
// If the peer answers with a legacy 0x02 FrameResponse (e.g. live sql:19.0.3
// over Pure-PQ mTLS 1.3), DoContext caches compat mode on the transport and
// retries once using 0x01/0x02 frames; if a compat peer later upgrades to
// 0x82/0x83, DoContext flips back automatically.
func (t *zapTransport) DoContext(ctx context.Context, path string, body []byte) (uint32, []byte, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	useCompat := t.compatV1.Load()
	status, out, retryOther, err := t.doOnce(ctx, path, body, useCompat)
	if retryOther && ctx.Err() == nil && (!t.pinned || !t.pinnedUsed.Load()) {
		nextCompat := !useCompat
		t.setCompatV1(nextCompat)
		if t.pinned {
			t.mu.Lock()
			t.pinnedDead = false
			t.mu.Unlock()
		}
		status, out, _, err = t.doOnce(ctx, path, body, nextCompat)
	}
	if err == nil && t.pinned {
		t.pinnedUsed.Store(true)
	}
	return status, out, err
}

func (t *zapTransport) doOnce(ctx context.Context, path string, body []byte, useCompat bool) (uint32, []byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, false, err
	}
	pc, err := t.acquire(ctx)
	if err != nil {
		return 0, nil, false, err
	}

	var canceled atomic.Bool
	var stop func() bool
	if ctx.Done() != nil {
		stop = context.AfterFunc(ctx, func() {
			canceled.Store(true)
			_ = pc.conn.SetDeadline(time.Now())
		})
	} else {
		stop = func() bool { return true }
	}

	dl, hasDL := ctx.Deadline()
	if !hasDL && t.timeout > 0 {
		dl = time.Now().Add(t.timeout)
		hasDL = true
	}
	if hasDL {
		_ = pc.conn.SetDeadline(dl)
	}

	var reqFrame []byte
	if useCompat {
		reqFrame = encodeCompatV1RequestPreEncoded(path, t.compatHdrBytes, body)
	} else {
		reqFrame = encodeNativeOpRequestPreEncoded(zapPostOpID(path), t.nativeHdrBytes, body)
	}

	if err := WriteNativeZAPFrame(pc.conn, reqFrame); err != nil {
		stop()
		t.release(pc, false)
		if ctx.Err() != nil {
			return 0, nil, false, ctx.Err()
		}
		return 0, nil, false, err
	}

	respRaw, respBP, err := readNativeZAPFramePooled(pc.br)
	if err != nil {
		stop()
		t.release(pc, false)
		if ctx.Err() != nil {
			return 0, nil, false, ctx.Err()
		}
		return 0, nil, false, err
	}

	msg, err := zaplib.Parse(respRaw)
	if err != nil {
		putZapFrameBuf(respBP)
		stop()
		t.release(pc, false)
		return 0, nil, false, err
	}

	mt := msg.Flags() >> 8
	if !useCompat && (mt == zapMsgCompatV1Response || mt == zapMsgCompatV1ResponseHead) {
		putZapFrameBuf(respBP)
		stop()
		t.release(pc, false)
		return 0, nil, true, nil
	}
	if useCompat && mt == ZapMsgOpResponse {
		putZapFrameBuf(respBP)
		stop()
		t.release(pc, false)
		return 0, nil, true, nil
	}

	var (
		status uint32
		out    []byte
	)
	if useCompat {
		if mt != zapMsgCompatV1Response && mt != zapMsgCompatV1ResponseHead {
			putZapFrameBuf(respBP)
			stop()
			t.release(pc, false)
			return 0, nil, false, fmt.Errorf("db: zap: unexpected message type 0x%02x, want 0x%02x", mt, zapMsgCompatV1Response)
		}
		root := msg.Root()
		status = uint32(root.Uint16(compatRespStatus))
		if status == 0 {
			status = http.StatusOK
		}
		isHead := mt == zapMsgCompatV1ResponseHead
		if !isHead {
			if p := root.Bytes(compatRespBody); len(p) > 0 {
				out = make([]byte, len(p))
				copy(out, p)
			}
		}
		putZapFrameBuf(respBP)

		if isHead {
			var buf bytes.Buffer
		compatLoop:
			for {
				chunkRaw, chunkBP, rerr := readNativeZAPFramePooled(pc.br)
				if rerr != nil {
					stop()
					t.release(pc, false)
					if ctx.Err() != nil {
						return 0, nil, false, ctx.Err()
					}
					return 0, nil, false, rerr
				}
				cmsg, cerr := zaplib.Parse(chunkRaw)
				if cerr != nil {
					putZapFrameBuf(chunkBP)
					stop()
					t.release(pc, false)
					return 0, nil, false, cerr
				}
				switch cmt := cmsg.Flags() >> 8; cmt {
				case zapMsgCompatV1Data:
					if data := cmsg.Root().Bytes(0); len(data) > 0 {
						buf.Write(data)
					}
					putZapFrameBuf(chunkBP)
				case zapMsgCompatV1End:
					putZapFrameBuf(chunkBP)
					out = buf.Bytes()
					break compatLoop
				default:
					putZapFrameBuf(chunkBP)
					stop()
					t.release(pc, false)
					return 0, nil, false, fmt.Errorf("db: zap: unexpected compat stream frame type 0x%02x", cmt)
				}
			}
		}
	} else {
		if mt != ZapMsgOpResponse {
			putZapFrameBuf(respBP)
			stop()
			t.release(pc, false)
			return 0, nil, false, fmt.Errorf("db: zap: unexpected message type 0x%02x, want 0x%02x", mt, ZapMsgOpResponse)
		}
		root := msg.Root()
		status = root.Uint32(zapOpRespStatus)
		if status == 0 {
			status = http.StatusOK
		}
		edgeFlags := root.Uint32(zapOpRespEdgeFlags)
		if edgeFlags&ZapEdgeFlagStreaming != 0 {
			var buf bytes.Buffer
			if p := root.Bytes(zapOpRespPayload); len(p) > 0 {
				buf.Write(p)
			}
			putZapFrameBuf(respBP)
			for {
				chunkRaw, chunkBP, rerr := readNativeZAPFramePooled(pc.br)
				if rerr != nil {
					stop()
					t.release(pc, false)
					if ctx.Err() != nil {
						return 0, nil, false, ctx.Err()
					}
					return 0, nil, false, rerr
				}
				cmsg, cerr := zaplib.Parse(chunkRaw)
				if cerr != nil {
					putZapFrameBuf(chunkBP)
					stop()
					t.release(pc, false)
					return 0, nil, false, cerr
				}
				if cmt := cmsg.Flags() >> 8; cmt != ZapMsgStreamFrame {
					putZapFrameBuf(chunkBP)
					stop()
					t.release(pc, false)
					return 0, nil, false, fmt.Errorf("db: zap: unexpected message type 0x%02x, want 0x%02x", cmt, ZapMsgStreamFrame)
				}
				croot := cmsg.Root()
				flags := croot.Uint32(zapSFFlags)
				if data := croot.Bytes(zapSFData); len(data) > 0 {
					buf.Write(data)
				}
				putZapFrameBuf(chunkBP)
				if flags&ZapStreamFlagEnd != 0 {
					break
				}
			}
			out = buf.Bytes()
		} else {
			if p := root.Bytes(zapOpRespPayload); len(p) > 0 {
				out = make([]byte, len(p))
				copy(out, p)
			}
			putZapFrameBuf(respBP)
		}
	}

	clean := stop() && !canceled.Load()
	if clean {
		_ = pc.conn.SetDeadline(time.Time{})
	}
	t.release(pc, clean)
	return status, out, false, nil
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
