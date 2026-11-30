package handler

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestOpsUploadTimeoutDiagnosticFromWire(t *testing.T) {
	setupOpsErrorLogTestQueue(t, 8)
	ops := service.NewOpsService(nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	keyUserID := int64(9)
	router := gin.New()
	router.Use(middleware.TrafficCapture(), OpsErrorLoggerMiddleware(ops))
	router.POST("/v1/messages", func(c *gin.Context) {
		c.Set(string(middleware.ContextKeyAPIKey), &service.APIKey{
			ID: 7, UserID: keyUserID, User: &service.User{ID: keyUserID},
		})
		_, err := httputil.ReadRequestBodyWithPrealloc(c.Request)
		if !middleware.RejectRequestBodyReadError(c, "anthropic", err) {
			t.Errorf("expected socket upload timeout, got %v", err)
			c.Status(http.StatusInternalServerError)
		}
	})
	declared := int64(4096)
	server := httptest.NewServer(httputil.WithBodyReadTimeout(router, 60*time.Millisecond))
	defer server.Close()

	var encoded bytes.Buffer
	gz := gzip.NewWriter(&encoded)
	_, err := io.WriteString(gz, strings.Repeat("x", 64<<10))
	require.NoError(t, err)
	require.NoError(t, gz.Close())
	gzipLength := int64(encoded.Len())
	for _, tc := range []struct {
		name     string
		headers  string
		body     string
		read     int64
		expected *int64
	}{
		{"first byte missing", "Content-Length: 4096", "", 0, &declared},
		{"partial body", "Content-Length: 4096", "part", 4, &declared},
		{"chunked", "Transfer-Encoding: chunked", "4\r\npart\r\n", 4, nil},
		{"gzip", fmt.Sprintf("Content-Encoding: gzip\r\nContent-Length: %d", gzipLength),
			string(encoded.Bytes()[:encoded.Len()/2]), int64(encoded.Len() / 2), &gzipLength},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, err := net.DialTimeout("tcp", server.Listener.Addr().String(), time.Second)
			require.NoError(t, err)
			defer func() { _ = conn.Close() }()
			require.NoError(t, conn.SetDeadline(time.Now().Add(4*time.Second)))
			_, err = fmt.Fprintf(conn, "POST /v1/messages HTTP/1.1\r\nHost: localhost\r\n%s\r\n\r\n%s", tc.headers, tc.body)
			require.NoError(t, err)
			resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
			require.NoError(t, err)
			defer func() { _ = resp.Body.Close() }()
			require.Equal(t, http.StatusRequestTimeout, resp.StatusCode)
			job := nextUploadDiagnosticJob(t)
			require.Equal(t, "Request body upload timed out", job.entry.ErrorMessage)
			require.Equal(t, &tc.read, job.entry.UploadBytesRead)
			require.Equal(t, tc.expected, job.entry.UploadContentLength)
			require.Equal(t, &keyUserID, job.entry.UserID)
		})
	}
}

func TestOpsUploadTimeoutDiagnosticIgnoresProvider408(t *testing.T) {
	setupOpsErrorLogTestQueue(t, 1)
	ops := service.NewOpsService(nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	router := gin.New()
	router.Use(middleware.TrafficCapture(), OpsErrorLoggerMiddleware(ops))
	router.POST("/v1/responses", func(c *gin.Context) {
		_, err := io.Copy(io.Discard, c.Request.Body)
		require.NoError(t, err)
		c.Set(service.OpsUpstreamStatusCodeKey, http.StatusRequestTimeout)
		// A provider or passthrough may use the same status and message text.
		c.JSON(http.StatusRequestTimeout, gin.H{"error": gin.H{
			"type": "upstream_error", "message": "Request body upload timed out",
		}})
	})
	router.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader("complete")))
	job := nextUploadDiagnosticJob(t)
	require.Equal(t, "upstream", job.entry.ErrorPhase)
	require.Nil(t, job.entry.UploadBytesRead)
	require.Nil(t, job.entry.UploadContentLength)
}

func nextUploadDiagnosticJob(t *testing.T) opsErrorLogJob {
	t.Helper()
	select {
	case job := <-opsErrorLogQueue:
		return job
	case <-time.After(2 * time.Second):
		t.Fatal("request finished without an ops error entry")
		return opsErrorLogJob{}
	}
}
