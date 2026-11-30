package middleware

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/httputil"
	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/pkg/uploadrate"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"golang.org/x/net/http/httpguts"
)

const requestUploadPolicyKey = "requestUploadPolicy"

type requestUploadPolicy struct {
	settings *service.SettingService
	redis    *redis.Client
	meter    *uploadrate.Meter
}

// RequestUploadPolicy makes the shared coordinator available before auth.
// Admission supplies the verified user before any model sniffing or decoding.
func RequestUploadPolicy(settings *service.SettingService, client *redis.Client, meter *uploadrate.Meter) gin.HandlerFunc {
	policy := &requestUploadPolicy{settings: settings, redis: client, meter: meter}
	return func(c *gin.Context) {
		hasBody := c.Request.Body != nil && c.Request.Body != http.NoBody
		if hasBody || httpguts.HeaderValuesContainsToken(c.Request.Header.Values("Upgrade"), "websocket") {
			c.Set(requestUploadPolicyKey, policy)
		}
		c.Next()
	}
}

// ApplyUserUploadThrottle installs pacing after authenticating an external request.
func ApplyUserUploadThrottle(c *gin.Context, user *service.User, refresh func(context.Context) (*service.User, error)) {
	value, _ := c.Get(requestUploadPolicyKey)
	policy, ok := value.(*requestUploadPolicy)
	if !ok || policy == nil {
		return
	}
	ws := httpguts.HeaderValuesContainsToken(c.Request.Header.Values("Upgrade"), "websocket")
	ctx := c.Request.Context()
	userID := user.ID
	if ws {
		progress := &uploadrate.Progress{}
		c.Request = c.Request.WithContext(uploadrate.WithProgress(ctx, progress))
		c.Writer = &uploadResponseWriter{ResponseWriter: c.Writer, policy: policy, userID: userID, ctx: c.Request.Context(), rates: policy.userRates(user, refresh, nil), progress: progress}
	}
	if c.Request.Body != nil && c.Request.Body != http.NoBody {
		bodyRates := policy.userRates(user, refresh, httputil.LimitThrottledBodyDrain)
		// Arm the drain guard even on rejection before the first body read.
		// A long upload can also pick up activation on a subsequent read.
		bodyRates(ctx)
		length := c.Request.ContentLength
		if length <= 0 {
			length = -1
		}
		body := c.Request.Body
		c.Request.Body = &uploadRequestBody{
			reader: uploadrate.NewReader(ctx, body, policy.redis, userID, length, bodyRates, nil, policy.meter),
			Closer: body, ctx: c,
		}
	}
}

type uploadRequestBody struct {
	reader *uploadrate.Reader
	io.Closer
	ctx *gin.Context
}

func (body *uploadRequestBody) Read(p []byte) (int, error) {
	n, err := body.reader.Read(p)
	if err != nil && err != io.EOF {
		response.RecordRequestBodyReadError(body.ctx, err)
	}
	return n, err
}

// Each reader owns its refresh state. A long upload picks up user edits and
// redemptions without adding a user lookup on admission or on every read.
func (policy *requestUploadPolicy) userRates(user *service.User, refresh func(context.Context) (*service.User, error), onEnabled func(context.Context)) func(context.Context) uploadrate.Rates {
	rates := userUploadRates(user)
	userID := user.ID
	nextRefresh := time.Now().Add(5 * time.Second)
	return func(ctx context.Context) uploadrate.Rates {
		if !policy.settings.IsRequestThrottleEnabled(ctx) {
			return uploadrate.Rates{}
		}
		if onEnabled != nil {
			onEnabled(ctx)
			onEnabled = nil
		}
		if !time.Now().Before(nextRefresh) {
			if updated, err := refresh(ctx); err == nil && updated != nil && updated.ID == userID {
				rates = userUploadRates(updated)
			}
			nextRefresh = time.Now().Add(5 * time.Second)
		}
		return rates
	}
}

func userUploadRates(u *service.User) uploadrate.Rates {
	return uploadrate.Rates{RequestMbps: service.EffectiveUploadMbps(u.RequestUploadMbps), UserMbps: service.EffectiveUploadMbps(u.UserUploadMbps)}
}

type uploadResponseWriter struct {
	gin.ResponseWriter
	policy   *requestUploadPolicy
	userID   int64
	ctx      context.Context
	rates    func(context.Context) uploadrate.Rates
	progress *uploadrate.Progress
}

func (w *uploadResponseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *uploadResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := w.ResponseWriter.Hijack()
	if err != nil {
		return nil, nil, err
	}
	var source io.Reader = conn
	// Frames pipelined with the upgrade may already be in Go's HTTP reader.
	// Move that prefix behind the throttle before the WS library resets it.
	if n := rw.Reader.Buffered(); n > 0 {
		prefix, _ := rw.Peek(n)
		source = io.MultiReader(bytes.NewReader(bytes.Clone(prefix)), conn)
	}
	ctx, cancel := context.WithCancel(w.ctx)
	limited := &uploadConn{Conn: conn, reader: uploadrate.NewReader(ctx, source, w.policy.redis, w.userID, -1, w.rates, w.progress, w.policy.meter), cancel: cancel}
	rw.Reader.Reset(limited)
	return limited, rw, nil
}

type uploadConn struct {
	net.Conn
	reader *uploadrate.Reader
	cancel context.CancelFunc
}

func (c *uploadConn) Read(p []byte) (int, error) { return c.reader.Read(p) }
func (c *uploadConn) Close() error               { c.cancel(); return c.Conn.Close() }
