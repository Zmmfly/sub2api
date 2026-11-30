package httputil

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestThrottledHTTP1EarlyResponseStopsUnreadUpload(t *testing.T) {
	for _, timeout := range []time.Duration{0, 3 * time.Second} {
		for _, mode := range []string{"fixed", "chunked", "close-body"} {
			t.Run(fmt.Sprintf("%s/idle-%s", mode, timeout), func(t *testing.T) {
				handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					LimitThrottledBodyDrain(r.Context())
					if _, err := io.ReadFull(r.Body, make([]byte, 1)); err != nil {
						t.Errorf("read prefix: %v", err)
					}
					if mode == "close-body" {
						_ = r.Body.Close()
					}
					w.WriteHeader(http.StatusForbidden)
					_ = http.NewResponseController(w).Flush()
				})
				s := httptest.NewServer(WithBodyReadTimeout(handler, timeout))
				defer s.Close()
				conn, err := net.Dial("tcp", s.Listener.Addr().String())
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = conn.Close() }()
				if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
					t.Fatal(err)
				}
				// Leave most of the 192 KiB body outstanding. Go normally drains
				// this amount to reuse the connection, including chunked bodies.
				wire := "POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 196608\r\n\r\nx"
				if mode == "chunked" {
					wire = "POST / HTTP/1.1\r\nHost: test\r\nTransfer-Encoding: chunked\r\n\r\n30000\r\nx"
				}
				if _, err := io.WriteString(conn, wire); err != nil {
					t.Fatal(err)
				}
				reader := bufio.NewReader(conn)
				resp, err := http.ReadResponse(reader, nil)
				if err != nil {
					t.Fatalf("rejection waited for upload: %v", err)
				}
				if resp.StatusCode != http.StatusForbidden {
					t.Fatalf("unexpected response: %s", resp.Status)
				}
				if _, err := io.ReadAll(resp.Body); err != nil {
					t.Fatal(err)
				}
				_ = resp.Body.Close()
				if _, err := reader.ReadByte(); err != io.EOF {
					t.Fatalf("connection still drains the rejected upload: %v", err)
				}
			})
		}
	}
}

func TestThrottledHTTP1DrainsOnlyApplicationReads(t *testing.T) {
	for _, complete := range []bool{true, false} {
		t.Run(fmt.Sprintf("throttled-%t", complete), func(t *testing.T) {
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && complete {
					LimitThrottledBodyDrain(r.Context())
					// A full-duplex response must allow the legitimate following body read.
					w.WriteHeader(http.StatusOK)
					_ = http.NewResponseController(w).Flush()
					if _, err := io.Copy(io.Discard, r.Body); err != nil {
						t.Error(err)
					}
				}
				_, _ = io.WriteString(w, r.Method)
			})
			s := httptest.NewServer(WithBodyReadTimeout(handler, time.Second))
			defer s.Close()
			conn, err := net.Dial("tcp", s.Listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = conn.Close() }()
			_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
			reader := bufio.NewReader(conn)
			_, err = io.WriteString(conn, "POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 4\r\n\r\n")
			if err != nil {
				t.Fatal(err)
			}
			if !complete {
				_, _ = io.WriteString(conn, "data")
			}
			resp, err := http.ReadResponse(reader, nil)
			if err != nil {
				t.Fatal(err)
			}
			if complete {
				_, _ = io.WriteString(conn, "data")
			}
			body, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if err != nil || string(body) != "POST" {
				t.Fatalf("first response %q: %v", body, err)
			}
			_, err = io.WriteString(conn, "GET / HTTP/1.1\r\nHost: test\r\n\r\n")
			if err != nil {
				t.Fatal(err)
			}
			resp, err = http.ReadResponse(reader, nil)
			if err != nil {
				t.Fatalf("keep-alive connection not reusable: %v", err)
			}
			defer func() { _ = resp.Body.Close() }()
			body, err = io.ReadAll(resp.Body)
			if err != nil || string(body) != "GET" {
				t.Fatalf("next response %q: %v", body, err)
			}
		})
	}
}

func TestThrottledHTTP2EarlyResponseKeepsConnection(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Errorf("unexpected protocol %s", r.Proto)
		}
		LimitThrottledBodyDrain(r.Context())
		if r.Method == http.MethodPost {
			if _, err := io.ReadFull(r.Body, make([]byte, 1)); err != nil {
				t.Error(err)
			}
			w.WriteHeader(http.StatusForbidden)
		}
		_, _ = io.WriteString(w, r.Method)
	})
	s := httptest.NewUnstartedServer(WithBodyReadTimeout(handler, time.Second))
	s.EnableHTTP2 = true
	s.StartTLS()
	defer s.Close()
	client := s.Client()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	reader, writer := io.Pipe()
	defer func() { _ = writer.Close() }()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.URL, reader)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = writer.Write([]byte("x")) }()
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil || !bytes.Equal(body, []byte("POST")) {
		t.Fatalf("first response %q: %v", body, err)
	}
	resp, err = client.Get(s.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err = io.ReadAll(resp.Body)
	if err != nil || strings.TrimSpace(string(body)) != "GET" {
		t.Fatalf("next response %q: %v", body, err)
	}
}
