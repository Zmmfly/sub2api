//go:build unit

package routes

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/handler"
	adminhandler "github.com/Wei-Shaw/sub2api/internal/handler/admin"
	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type routeUploadRateUsers struct{ service.UserRepository }

func (routeUploadRateUsers) GetByID(_ context.Context, id int64) (*service.User, error) {
	role := service.RoleUser
	if id == 1 {
		role = service.RoleAdmin
	}
	return &service.User{ID: id, Role: role, Status: service.StatusActive}, nil
}

func (routeUploadRateUsers) GetUserAvatar(context.Context, int64) (*service.UserAvatar, error) {
	return nil, nil
}

type routeUploadRateKeys struct {
	service.ScopedAdminKeyRepository
	items map[string]*service.ScopedAdminKey
}

func (r *routeUploadRateKeys) InsertScopedAdminKey(_ context.Context, key *service.ScopedAdminKey) error {
	r.items[key.ID] = key
	return nil
}

func (r *routeUploadRateKeys) GetScopedAdminKey(_ context.Context, id string) (*service.ScopedAdminKey, error) {
	if key, ok := r.items[id]; ok {
		return key, nil
	}
	return nil, service.ErrScopedAdminKeyNotFound
}

func (r *routeUploadRateKeys) TouchScopedAdminKey(context.Context, string, string, time.Time, string, time.Time) error {
	return nil
}

func (routeUploadRateUsers) UpdateUserLastActiveAt(context.Context, int64, time.Time) error {
	return nil
}

type routeUploadRateSource struct {
	active map[int64]float64
	calls  int
	err    error
}

func (s *routeUploadRateSource) Rates(_ context.Context, ids []int64) (map[int64]float64, error) {
	s.calls++
	rates := make(map[int64]float64, len(ids))
	for _, id := range ids {
		rates[id] = s.active[id]
	}
	return rates, s.err
}

func (s *routeUploadRateSource) ActiveRates(context.Context) (map[int64]float64, error) {
	s.calls++
	return s.active, s.err
}

func TestUploadRateRoutesAuthenticateAndScopeLiveSamples(t *testing.T) {
	gin.SetMode(gin.TestMode)
	settings := service.NewSettingService(&mcpRouteSettingsRepo{values: map[string]string{}}, nil)
	settings.SetScopedAdminKeyRepository(&routeUploadRateKeys{items: map[string]*service.ScopedAdminKey{}})
	scopedKey := func(permission string) string {
		key, _, err := settings.CreateScopedAdminKey(t.Context(), service.ScopedAdminKeyInput{
			Name: permission, Enabled: true, Policy: adminaccess.Policy{GlobalPermissions: []string{permission}},
		}, 1)
		require.NoError(t, err)
		return key
	}
	userKey, opsKey, balanceKey := scopedKey("users.read"), scopedKey("ops.read"), scopedKey("users.balance.read")
	users := service.NewUserService(&routeUploadRateUsers{}, nil, nil, nil)
	cfg := &config.Config{JWT: config.JWTConfig{Secret: "upload-rate-route-unit-test", ExpireHour: 1}}
	auth := service.NewAuthService(nil, nil, nil, nil, cfg, nil, nil, nil, nil, nil, nil, nil, nil)
	token := func(id int64) string {
		u, err := users.GetByID(t.Context(), id)
		require.NoError(t, err)
		value, err := auth.GenerateToken(t.Context(), u)
		require.NoError(t, err)
		return "Bearer " + value
	}
	userToken, adminToken := token(2), token(1)
	ops := service.NewOpsService(nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	h := &handler.Handlers{Usage: &handler.UsageHandler{}, Admin: &handler.AdminHandlers{User: &adminhandler.UserHandler{}, Ops: adminhandler.NewOpsHandler(ops)}}
	meter := &routeUploadRateSource{active: map[int64]float64{1: 8, 2: 1.25, 9: 3.75}}
	router := gin.New()
	router.Use(middleware.UploadRateContext(meter))
	v1 := router.Group("/api/v1")
	audit := middleware.AuditLogMiddleware(func(c *gin.Context) { c.Next() })
	RegisterUserRoutes(v1, h, middleware.NewJWTAuthMiddleware(auth, users, settings, nil), audit, nil, nil)
	RegisterAdminRoutes(v1, h, middleware.NewAdminAuthMiddleware(auth, users, settings, nil), audit,
		middleware.StepUpAuthMiddleware(func(c *gin.Context) { c.AbortWithStatus(http.StatusForbidden) }), nil, nil)

	const self = "/api/v1/usage/dashboard/upload-rate"
	const batch = "/api/v1/admin/users/upload-rates"
	const active = "/api/v1/admin/ops/user-upload-rates"
	const concurrency = "/api/v1/admin/ops/user-concurrency"
	const pageQuery = "?user_ids=9,77,1,9"
	type testCase struct {
		name, path, header, credential string
		code, reads                    int
		wantData                       string
	}
	check := func(t *testing.T, tc testCase) {
		t.Helper()
		before := meter.calls
		req := httptest.NewRequest(http.MethodGet, tc.path, nil)
		if tc.header != "" {
			req.Header.Set(tc.header, tc.credential)
		}
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)
		require.Equal(t, tc.code, w.Code, w.Body.String())
		require.Equal(t, tc.reads, meter.calls-before)
		if tc.code != http.StatusForbidden && tc.code != http.StatusUnauthorized {
			require.Contains(t, w.Header().Get("Cache-Control"), "no-store")
		}
		if tc.wantData != "" {
			var envelope struct{ Data json.RawMessage }
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &envelope))
			require.JSONEq(t, tc.wantData, string(envelope.Data))
		}
	}
	for _, tc := range []testCase{
		{"anonymous self", self, "", "", 401, 0, ""},
		{"self cannot select another user", self + "?user_id=1&user_ids=1", "Authorization", userToken, 200, 1, `{"upload_mbps":1.25}`},
		{"non-admin cannot sample users", batch + pageQuery, "Authorization", userToken, 403, 0, ""},
		{"non-admin cannot enumerate uploaders", active, "Authorization", userToken, 403, 0, ""},
		{"admin batch scopes IDs and includes idle", batch + pageQuery, "Authorization", adminToken, 200, 1, `{"upload_mbps_by_user":{"1":8,"9":3.75,"77":0}}`},
		{"scoped user key", batch + "?user_ids=9", "x-api-key", userKey, 200, 1, `{"upload_mbps_by_user":{"9":3.75}}`},
		{"scoped user key cannot enumerate", active, "x-api-key", userKey, 403, 0, ""},
		{"scoped ops key cannot read user management", batch + pageQuery, "x-api-key", opsKey, 403, 0, ""},
		{"unrelated scoped key cannot sample users", batch + pageQuery, "x-api-key", balanceKey, 403, 0, ""},
		{"scoped ops key enumerates current uploads", active, "x-api-key", opsKey, 200, 1, `{"enabled":true,"upload_mbps_by_user":{"1":8,"2":1.25,"9":3.75}}`},
		{"concurrency includes uploaders by default", concurrency, "x-api-key", opsKey, 200, 1, ""},
		{"concurrency skips the upload meter when hidden", concurrency + "?include_uploading=false", "x-api-key", opsKey, 200, 0, ""},
		{"missing ids", batch, "Authorization", adminToken, 400, 0, ""},
		{"invalid id", batch + "?user_ids=1,-2", "Authorization", adminToken, 400, 0, ""},
		{"empty element", batch + "?user_ids=2,,1", "Authorization", adminToken, 400, 0, ""},
		{"page size limit", batch + "?user_ids=" + strings.Repeat("1,", 500) + "1", "Authorization", adminToken, 400, 0, ""},
	} {
		t.Run(tc.name, func(t *testing.T) { check(t, tc) })
	}
	ops.SetMonitoringEnabled(true, false)
	check(t, testCase{"realtime off", active, "x-api-key", opsKey, 200, 0, `{"enabled":false,"upload_mbps_by_user":{}}`})
	ops.SetMonitoringEnabled(false, true)
	check(t, testCase{"monitoring off", active, "x-api-key", opsKey, 404, 0, ""})
	ops.SetMonitoringEnabled(true, true)
	meter.err = errors.New("Redis unavailable")
	for _, tc := range []testCase{
		{"self unavailable", self, "Authorization", userToken, 503, 1, ""},
		{"batch unavailable", batch + pageQuery, "x-api-key", userKey, 503, 1, ""},
		{"active unavailable", active, "x-api-key", opsKey, 503, 1, ""},
	} {
		t.Run(tc.name, func(t *testing.T) { check(t, tc) })
	}
}
