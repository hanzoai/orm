package db

import (
	"bufio"
	"context"
	"net"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// trackedListener remembers the connections it accepts, so a test can end them
// the way a restarting server does.
type trackedListener struct {
	net.Listener
	mu    sync.Mutex
	conns []net.Conn
}

func (l *trackedListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.mu.Lock()
		l.conns = append(l.conns, c)
		l.mu.Unlock()
	}
	return c, err
}

func (l *trackedListener) dropAll() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.conns {
		_ = c.Close()
	}
	l.conns = nil
}

func serveNativeZAPConn(c net.Conn, fn func(opID string, payload []byte) (status uint32, body []byte, chunks [][]byte)) {
	defer c.Close()
	br := bufio.NewReader(c)
	for {
		raw, err := ReadNativeZAPFrame(br)
		if err != nil {
			return
		}
		opID, _, payload, err := DecodeNativeOpRequest(raw)
		if err != nil {
			return
		}
		status, body, chunks := fn(opID, payload)
		var edgeFlags uint32
		if len(chunks) > 0 {
			edgeFlags = ZapEdgeFlagStreaming
		}
		respFrame := EncodeNativeOpResponseWithFlags(status, edgeFlags, []ZapHeaderPair{
			{Key: "Content-Type", Value: "application/json"},
		}, body)
		if err := WriteNativeZAPFrame(c, respFrame); err != nil {
			return
		}
		for i, ch := range chunks {
			var sfFlags uint32
			if i == len(chunks)-1 {
				sfFlags = ZapStreamFlagEnd
			}
			sf := EncodeNativeStreamFrame(uint64(i+1), sfFlags, "s1", ch)
			if err := WriteNativeZAPFrame(c, sf); err != nil {
				return
			}
		}
	}
}

// A server that ends every connection between two requests — a restart, a
// failover — costs the next statement nothing: it is sent again on a fresh one.
func TestZapStatementSurvivesAServerThatDroppedItsConnections(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tl := &trackedListener{Listener: ln}
	go func() {
		for {
			c, aerr := tl.Accept()
			if aerr != nil {
				return
			}
			go serveNativeZAPConn(c, func(_ string, _ []byte) (uint32, []byte, [][]byte) {
				return http.StatusOK, []byte(`[{"id":"k1","data":{"name":"one"}}]`), nil
			})
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })

	z, err := NewZapDB(&ZapConfig{Addr: ln.Addr().String(), Backend: ZapSQL, QueryTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = z.Close() })

	var got map[string]any
	if err := z.Get(context.Background(), z.NewKey("k", "k1", 0, nil), &got); err != nil {
		t.Fatalf("first get: %v", err)
	}
	tl.dropAll()
	time.Sleep(50 * time.Millisecond)
	if err := z.Get(context.Background(), z.NewKey("k", "k1", 0, nil), &got); err != nil {
		t.Fatalf("get after the server dropped its connections: %v", err)
	}
	if got["name"] != "one" {
		t.Fatalf("got %v", got)
	}
}

// TestZapStreaming0x84Response verifies that 0x83 OpResponse with
// ZapEdgeFlagStreaming followed by 0x84 StreamFrame chunks reassembles cleanly.
func TestZapStreaming0x84Response(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			c, aerr := ln.Accept()
			if aerr != nil {
				return
			}
			go serveNativeZAPConn(c, func(_ string, _ []byte) (uint32, []byte, [][]byte) {
				return http.StatusOK, []byte(`[{"id":"k1",`), [][]byte{
					[]byte(`"data":{"name":`),
					[]byte(`"streamed"}}]`),
				}
			})
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })

	z, err := NewZapDB(&ZapConfig{Addr: ln.Addr().String(), Backend: ZapSQL, QueryTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = z.Close() })

	var got map[string]any
	if err := z.Get(context.Background(), z.NewKey("k", "k1", 0, nil), &got); err != nil {
		t.Fatalf("streaming get: %v", err)
	}
	if got["name"] != "streamed" {
		t.Fatalf("got %v, want streamed", got)
	}
}

// TestZapUDSRoundTrip verifies native binary ZAP over Unix domain socket
// using the canonical zap:///path/to.sock scheme.
func TestZapUDSRoundTrip(t *testing.T) {
	sock := filepath.Join(t.TempDir(), "hanzod.zap.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	go func() {
		for {
			c, aerr := ln.Accept()
			if aerr != nil {
				return
			}
			go serveNativeZAPConn(c, func(_ string, _ []byte) (uint32, []byte, [][]byte) {
				return http.StatusOK, []byte(`[{"id":"k1","data":{"name":"uds-ok"}}]`), nil
			})
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })

	z, err := NewZapDB(&ZapConfig{Addr: "zap://" + sock, Backend: ZapSQL, QueryTimeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("NewZapDB(zap://UDS): %v", err)
	}
	t.Cleanup(func() { _ = z.Close() })

	var got map[string]any
	if err := z.Get(context.Background(), z.NewKey("k", "k1", 0, nil), &got); err != nil {
		t.Fatalf("UDS get: %v", err)
	}
	if got["name"] != "uds-ok" {
		t.Fatalf("got %v, want uds-ok", got)
	}
}
