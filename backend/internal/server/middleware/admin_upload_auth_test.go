//go:build unit

package middleware

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	"github.com/Wei-Shaw/sub2api/internal/pkg/uploadrate"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

type adminUploadUserRepo struct {
	*stubUserRepo
	first *service.User
}

func (r *adminUploadUserRepo) GetFirstAdmin(context.Context) (*service.User, error) {
	return r.first, nil
}

func TestAdminUploadThrottleAfterAuthentication(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx := context.Background()
	cfg := &config.Config{JWT: config.JWTConfig{Secret: "test-secret", ExpireHour: 1}}
	first := service.User{ID: 9, Role: service.RoleAdmin, Status: service.StatusActive, UserUploadMbps: 1, RequestUploadMbps: 3}
	second := service.User{ID: 11, Role: service.RoleAdmin, Status: service.StatusActive, UserUploadMbps: 2, RequestUploadMbps: 1}
	users := service.NewUserService(&adminUploadUserRepo{
		stubUserRepo: &stubUserRepo{getByID: func(_ context.Context, id int64) (*service.User, error) {
			if id == second.ID {
				user := second
				return &user, nil
			}
			return nil, service.ErrUserNotFound
		}},
		first: &first,
	}, nil, nil, nil)
	settings := service.NewSettingService(&bmSettingRepo{values: map[string]string{
		service.SettingKeyRequestThrottleEnabled: "true",
		service.SettingKeyAdminAPIKey:            "global-key",
	}}, cfg)
	settings.SetScopedAdminKeyRepository(&adminAuthKeyRepo{})
	scopedKey, _, err := settings.CreateScopedAdminKey(ctx, service.ScopedAdminKeyInput{
		Name: "uploads", Enabled: true, ConfirmFullAccess: true, Policy: adminaccess.Policy{FullAccess: true},
	}, second.ID)
	require.NoError(t, err)
	auth := service.NewAuthService(nil, nil, nil, nil, cfg, settings, nil, nil, nil, nil, nil, nil, nil)
	token, err := auth.GenerateToken(ctx, &second)
	require.NoError(t, err)
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	router := gin.New()
	router.Use(RequestUploadPolicy(settings, client, nil), gin.HandlerFunc(NewAdminAuthMiddleware(auth, users, settings, nil)))
	const path = "/api/v1/admin/users"
	router.POST(path, func(c *gin.Context) {
		user, ok := GetAuthSubjectFromContext(c)
		require.True(t, ok)
		if _, err := io.Copy(io.Discard, c.Request.Body); err != nil {
			t.Errorf("read upload: %v", err)
			c.AbortWithStatus(http.StatusBadRequest)
			return
		}
		c.JSON(http.StatusOK, user.UserID)
	})
	router.GET(path, func(c *gin.Context) {
		require.NotNil(t, uploadrate.ProgressFromContext(c.Request.Context()), "the verified WebSocket connection must have an upload progress meter")
		c.Status(http.StatusNoContent)
	})

	for _, tc := range []struct {
		name, header, credential string
		userID                   string
	}{
		{"JWT", "Authorization", "Bearer " + token, "11"},
		{"global API key", "x-api-key", "global-key", "9"},
		{"scoped API key", "x-api-key", scopedKey, "11"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodPost, path, strings.NewReader(strings.Repeat("x", 50_000)))
			request.Header.Set(tc.header, tc.credential)
			recorder := httptest.NewRecorder()
			started := time.Now()
			router.ServeHTTP(recorder, request)
			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
			require.JSONEq(t, tc.userID, recorder.Body.String())
			// 50 kB at the narrower 1 Mbps takes 400 ms including the initial burst.
			require.Greater(t, time.Since(started), 270*time.Millisecond)
		})
	}
	t.Run("WebSocket subprotocol", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Upgrade", "websocket")
		req.Header.Set("Connection", "Upgrade")
		req.Header.Set("Sec-WebSocket-Protocol", "sub2api-admin, jwt."+token)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		require.Equal(t, http.StatusNoContent, rec.Code, rec.Body.String())
	})
}
