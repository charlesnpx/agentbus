//go:build darwin || linux

package service

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/charlesnpx/agentbus/internal/protocol"
)

func TestConnectionHalfClosedPipelinedRequestsReceiveAllResponses(t *testing.T) {
	server := newTestServer(t, shortTestDir(t), Config{})
	socketPath := filepath.Join(shortTestDir(t), "halfclose.sock")
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketPath, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		conn, acceptErr := listener.Accept()
		if acceptErr != nil {
			return
		}
		(&connection{server: server, conn: conn}).serve()
	}()

	clientConn, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: socketPath, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	defer clientConn.Close()

	if err := clientConn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}

	helloReq := protocol.Request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`"1"`),
		Method:  protocol.MethodHello,
		Params:  mustJSON(t, protocol.HelloParams{ClientProtocolVersion: ProtocolVersion, Token: server.token}),
	}
	listReq := protocol.Request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`"2"`),
		Method:  protocol.MethodJobList,
		Params:  json.RawMessage(`{}`),
	}
	var payload bytes.Buffer
	if err := writeFrame(&payload, helloReq); err != nil {
		t.Fatal(err)
	}
	if err := writeFrame(&payload, listReq); err != nil {
		t.Fatal(err)
	}
	if _, err := clientConn.Write(payload.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := clientConn.CloseWrite(); err != nil {
		t.Fatal(err)
	}

	reader := bufio.NewReader(clientConn)
	var responses []protocol.Response
	for {
		line, err := reader.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			var resp protocol.Response
			if unmarshalErr := json.Unmarshal(bytes.TrimSpace(line), &resp); unmarshalErr != nil {
				t.Fatalf("unmarshal response %d: %v (line=%q)", len(responses)+1, unmarshalErr, line)
			}
			responses = append(responses, resp)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read response %d: %v", len(responses)+1, err)
		}
	}

	if len(responses) != 2 {
		t.Fatalf("got %d responses, want 2: %+v", len(responses), responses)
	}
	if string(responses[0].ID) != `"1"` || responses[0].Error != nil {
		t.Fatalf("hello response = %+v, want id \"1\" with no error", responses[0])
	}
	if string(responses[1].ID) != `"2"` || responses[1].Error != nil {
		t.Fatalf("job.list response = %+v, want id \"2\" with no error", responses[1])
	}

	select {
	case <-serveDone:
	case <-time.After(2 * time.Second):
		t.Fatal("connection.serve did not finish after half-closed pipelined requests")
	}
}

func TestConnectionValidFrameFollowedByOversizedFrame(t *testing.T) {
	server := newTestServer(t, t.TempDir(), Config{})
	client, daemon := net.Pipe()
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		(&connection{server: server, conn: daemon}).serve()
	}()

	var payload bytes.Buffer
	if err := writeFrame(&payload, protocol.Request{
		JSONRPC: "2.0",
		ID:      json.RawMessage(`"1"`),
		Method:  protocol.MethodHello,
		Params:  mustJSON(t, protocol.HelloParams{ClientProtocolVersion: ProtocolVersion, Token: server.token}),
	}); err != nil {
		t.Fatal(err)
	}
	payload.WriteString(`{"jsonrpc":"2.0","id":"2","method":"job.list","params":{"padding":"`)
	payload.Write(bytes.Repeat([]byte("x"), 4*1024*1024))
	payload.WriteString("\"}}\n")

	writeDone := make(chan error, 1)
	go func() {
		_, err := client.Write(payload.Bytes())
		writeDone <- err
	}()

	if err := client.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(client)

	line1, err := reader.ReadBytes('\n')
	if err != nil {
		t.Fatalf("read first response: %v", err)
	}
	var resp1 protocol.Response
	if err := json.Unmarshal(bytes.TrimSpace(line1), &resp1); err != nil {
		t.Fatalf("unmarshal first response: %v", err)
	}
	if string(resp1.ID) != `"1"` || resp1.Error != nil {
		t.Fatalf("first response = %+v, want id \"1\" with no error", resp1)
	}

	line2, err := reader.ReadBytes('\n')
	if err != nil {
		t.Fatalf("read oversized error response: %v", err)
	}
	var resp2 protocol.Response
	if err := json.Unmarshal(bytes.TrimSpace(line2), &resp2); err != nil {
		t.Fatalf("unmarshal oversized error response: %v", err)
	}
	if resp2.Error == nil || resp2.Error.Data.Code != protocol.ErrorInvalidTaskSpec || !strings.Contains(resp2.Error.Message, "4194304") {
		t.Fatalf("second response = %+v, want invalid_task_spec oversized frame error", resp2)
	}

	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-writeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("oversized request writer did not unblock")
	}
	select {
	case <-serveDone:
	case <-time.After(2 * time.Second):
		t.Fatal("connection.serve did not finish after oversized frame")
	}
}
