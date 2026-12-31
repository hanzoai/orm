package db

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	zaplib "lux.network/zap"
)

func buildTestCompatV1Response(status uint16, body []byte) []byte {
	b := zaplib.NewBuilder(compatRespSlotSize + len(body) + 64)
	ob := b.StartObject(compatRespSlotSize)
	ob.SetUint16(compatRespStatus, status)
	ob.SetText(8, http.StatusText(int(status)))
	ob.SetText(16, "ZAP-HTTP/1.0")
	if len(body) > 0 {
		ob.SetBytes(compatRespBody, body)
	}
	ob.FinishAsRoot()
	return b.FinishWithFlags(zapMsgCompatV1Response << 8)
}

func buildTestCompatV1Head(status uint16) []byte {
	b := zaplib.NewBuilder(compatRespSlotSize + 64)
	ob := b.StartObject(compatRespSlotSize)
	ob.SetUint16(compatRespStatus, status)
	ob.SetText(16, "ZAP-HTTP/1.0")
	ob.FinishAsRoot()
	return b.FinishWithFlags(zapMsgCompatV1ResponseHead << 8)
}

func buildTestCompatV1Data(chunk []byte) []byte {
	b := zaplib.NewBuilder(16 + len(chunk) + 32)
	ob := b.StartObject(8)
	if len(chunk) > 0 {
		ob.SetBytes(0, chunk)
	}
	ob.FinishAsRoot()
	return b.FinishWithFlags(zapMsgCompatV1Data << 8)
}

func buildTestCompatV1End() []byte {
	b := zaplib.NewBuilder(32)
	ob := b.StartObject(8)
	ob.FinishAsRoot()
	return b.FinishWithFlags(zapMsgCompatV1End << 8)
}

func decodeTestCompatV1Headers(raw []byte) (map[string]string, error) {
	out := make(map[string]string)
	if len(raw) == 0 {
		return out, nil
	}
	if len(raw) < 4 {
		return nil, errors.New("short header block")
	}
	n := binary.LittleEndian.Uint32(raw[:4])
	off := 4
	for i := uint32(0); i < n; i++ {
		if off+4 > len(raw) {
			return nil, errors.New("short key len")
		}
		kl := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 4
		if off+kl+4 > len(raw) {
			return nil, errors.New("short key/val len")
		}
		k := string(raw[off : off+kl])
		off += kl
		vl := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 4
		if off+vl > len(raw) {
			return nil, errors.New("short val")
		}
		v := string(raw[off : off+vl])
		off += vl
		out[k] = v
	}
	return out, nil
}

func TestZapCompatV1FallbackAndRollingUpgrade(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	// mode: 1 = legacy 0x01/0x02 (sql:19.0.3), 2 = native 0x82/0x83
	var serverMode atomic.Int32
	serverMode.Store(1)

	var seenNative atomic.Int32
	var seenCompat atomic.Int32

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				br := bufio.NewReader(c)
				for {
					raw, err := ReadNativeZAPFrame(br)
					if err != nil {
						return
					}
					msg, err := zaplib.Parse(raw)
					if err != nil {
						return
					}
					mt := msg.Flags() >> 8
					mode := serverMode.Load()

					if mode == 1 {
						// Emulate sql:19.0.3 (zap-proto.io/http Server):
						// reject non-0x01 with 400 in an 0x02 FrameResponse and close conn.
						if mt != zapMsgCompatV1Request {
							_ = WriteNativeZAPFrame(c, buildTestCompatV1Response(http.StatusBadRequest, []byte("malformed request frame")))
							return
						}
						seenCompat.Add(1)
						root := msg.Root()
						method := root.Text(compatReqMethod)
						target := root.Text(compatReqTarget)
						hdrs, herr := decodeTestCompatV1Headers(root.Bytes(compatReqHeaders))
						if method != http.MethodPost || herr != nil || hdrs["Content-Type"] != "application/json" {
							_ = WriteNativeZAPFrame(c, buildTestCompatV1Response(http.StatusBadRequest, []byte("bad headers")))
							return
						}
						if target == "/stream" {
							_ = WriteNativeZAPFrame(c, buildTestCompatV1Head(http.StatusOK))
							_ = WriteNativeZAPFrame(c, buildTestCompatV1Data([]byte(`{"ok":`)))
							_ = WriteNativeZAPFrame(c, buildTestCompatV1Data([]byte(`true}`)))
							_ = WriteNativeZAPFrame(c, buildTestCompatV1End())
							continue
						}
						_ = WriteNativeZAPFrame(c, buildTestCompatV1Response(http.StatusOK, []byte(`{"mode":"v1","path":"`+target+`"}`)))
						continue
					}

					// mode == 2: native 0x82/0x83 server rejects 0x01 with 0x83 400 and closes conn.
					if mt != ZapMsgOpRequest {
						_ = WriteNativeZAPFrame(c, EncodeNativeOpResponse(http.StatusBadRequest, nil, []byte("want 0x82")))
						return
					}
					seenNative.Add(1)
					opID, _, _, derr := DecodeNativeOpRequest(raw)
					if derr != nil {
						return
					}
					_ = WriteNativeZAPFrame(c, EncodeNativeOpResponse(http.StatusOK, nil, []byte(`{"mode":"v2","op":"`+opID+`"}`)))
				}
			}(conn)
		}
	}()

	tr := newZapTransportWithDialer("tcp", ln.Addr().String(), nil, 5*time.Second, false)
	defer tr.Close()

	ctx := context.Background()

	// 1. First call probes 0x82 -> peer replies 0x02 400 & closes -> auto-switches to 0x01/0x02 and succeeds.
	status, body, err := tr.DoContext(ctx, "/query", []byte(`{"sql":"SELECT 1"}`))
	if err != nil {
		t.Fatalf("first query failed: %v", err)
	}
	if status != http.StatusOK || string(body) != `{"mode":"v1","path":"/query"}` {
		t.Fatalf("unexpected v1 response: status=%d body=%s", status, string(body))
	}
	if !tr.compatV1.Load() {
		t.Fatalf("expected compatV1=true after 0x02 reply")
	}

	// 2. Second call goes directly to 0x01 with zero 0x82 probe.
	status, body, err = tr.DoContext(ctx, "/exec", []byte(`{"sql":"SELECT 2"}`))
	if err != nil {
		t.Fatalf("second query failed: %v", err)
	}
	if status != http.StatusOK || string(body) != `{"mode":"v1","path":"/exec"}` {
		t.Fatalf("unexpected second v1 response: status=%d body=%s", status, string(body))
	}

	// 3. Streaming 0x03/0x04/0x05 response works cleanly.
	status, body, err = tr.DoContext(ctx, "/stream", []byte(`{}`))
	if err != nil {
		t.Fatalf("stream query failed: %v", err)
	}
	if status != http.StatusOK || string(body) != `{"ok":true}` {
		t.Fatalf("unexpected stream response: status=%d body=%s", status, string(body))
	}

	// 4. Pinned transaction inherits compatV1 from parent transport.
	pinned := tr.newPinned(5 * time.Second)
	status, body, err = pinned.DoContext(ctx, "/control", []byte(`{"action":"begin"}`))
	if err != nil || status != http.StatusOK || string(body) != `{"mode":"v1","path":"/control"}` {
		t.Fatalf("pinned tx failed: status=%d body=%s err=%v", status, string(body), err)
	}
	_ = pinned.Close()

	// 5. Fresh pinned transaction on a brand-new transport also negotiates 0x01/0x02 on BEGIN and propagates to parent.
	trFresh := newZapTransportWithDialer("tcp", ln.Addr().String(), nil, 5*time.Second, false)
	defer trFresh.Close()
	pinnedFresh := trFresh.newPinned(5 * time.Second)
	status, body, err = pinnedFresh.DoContext(ctx, "/control", []byte(`{"action":"begin"}`))
	if err != nil || status != http.StatusOK {
		t.Fatalf("fresh pinned tx failed: status=%d body=%s err=%v", status, string(body), err)
	}
	if !trFresh.compatV1.Load() {
		t.Fatalf("expected parent transport to inherit compatV1=true from pinned tx")
	}
	_ = pinnedFresh.Close()

	// 6. Server rolls forward to native 0x82/0x83 -> existing transport auto-flips back to 0x82/0x83!
	tr.CloseIdleConnections()
	serverMode.Store(2)
	status, body, err = tr.DoContext(ctx, "/query", []byte(`{"sql":"SELECT 3"}`))
	if err != nil {
		t.Fatalf("rolling upgrade query failed: %v", err)
	}
	if status != http.StatusOK || string(body) != `{"mode":"v2","op":"POST /query"}` {
		t.Fatalf("unexpected v2 response: status=%d body=%s", status, string(body))
	}
	if tr.compatV1.Load() {
		t.Fatalf("expected compatV1=false after peer upgraded to 0x82/0x83")
	}
	if seenCompat.Load() < 4 || seenNative.Load() != 1 {
		t.Fatalf("unexpected call counts: compat=%d native=%d", seenCompat.Load(), seenNative.Load())
	}
}
