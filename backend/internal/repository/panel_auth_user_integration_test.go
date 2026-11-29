//go:build integration

package repository

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestPanelAuthenticationQueriesOneFreshUserRow(t *testing.T) {
	ctx := t.Context()
	var queries []string
	driver := dialect.Debug(entsql.OpenDB(dialect.Postgres, integrationDB), func(fields ...any) {
		queries = append(queries, fmt.Sprint(fields...))
	})
	client := dbent.NewClient(dbent.Driver(driver))
	// Route both Ent and direct SQL through the recording driver. A profile
	// avatar lookup would otherwise escape the query-count assertion.
	repo := newUserRepositoryWithSQL(client, driver.(*dialect.DebugDriver))
	users := service.NewUserService(repo, nil, nil, nil)
	lastActive := time.Now().UTC().Truncate(time.Microsecond)
	u, err := client.User.Create().SetEmail(fmt.Sprintf("auth-projection-%d@example.com", time.Now().UnixNano())).
		SetPasswordHash("initial").SetRole(service.RoleAdmin).SetStatus(service.StatusActive).SetConcurrency(7).
		SetLastActiveAt(lastActive).SetRequestUploadMbps(11).SetUserUploadMbps(19).Save(ctx)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := integrationDB.ExecContext(context.Background(), "DELETE FROM users WHERE id = $1", u.ID)
		require.NoError(t, err)
	})

	assertOneQuery := func() {
		t.Helper()
		require.Len(t, queries, 1)
		require.Contains(t, queries[0], `FROM "users"`)
		require.Contains(t, queries[0], `"deleted_at" IS NULL`)
		require.NotContains(t, queries[0], "user_allowed_groups")
		require.NotContains(t, queries[0], "user_avatars")
		require.NotContains(t, queries[0], "balance")
	}
	queries = nil
	identity, err := users.GetUserForPanelAuth(ctx, u.ID)
	require.NoError(t, err)
	assertOneQuery()
	require.Equal(t, 11, identity.RequestUploadMbps)
	require.Equal(t, 19, identity.UserUploadMbps)
	require.True(t, identity.LastActiveAt.Equal(lastActive))

	cfg := &config.Config{}
	cfg.JWT.Secret, cfg.JWT.AccessTokenExpireMinutes = "integration-signing-key", 5
	auth := service.NewAuthService(nil, repo, nil, nil, cfg, nil, nil, nil, nil, nil, nil, nil, nil)
	issue := func() string {
		t.Helper()
		full, err := users.GetByID(ctx, u.ID)
		require.NoError(t, err)
		token, err := auth.GenerateToken(ctx, full)
		require.NoError(t, err)
		return token
	}
	router := gin.New()
	checkIdentity := func(c *gin.Context) {
		subject, ok := middleware.GetAuthSubjectFromContext(c)
		require.True(t, ok)
		require.Equal(t, u.ID, subject.UserID)
		require.Equal(t, 7, subject.Concurrency)
		c.Status(http.StatusNoContent)
	}
	router.GET("/self", gin.HandlerFunc(middleware.NewJWTAuthMiddleware(auth, users, nil, nil)), checkIdentity)
	router.GET("/admin", gin.HandlerFunc(middleware.NewAdminAuthMiddleware(auth, users, nil, nil)), checkIdentity)
	check := func(path, token string, status int, code string) {
		t.Helper()
		queries = nil
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		router.ServeHTTP(w, req)
		assertOneQuery()
		require.Equal(t, status, w.Code)
		if code != "" {
			require.Contains(t, w.Body.String(), `"code":"`+code+`"`)
		}
	}
	token := issue()
	check("/self", token, http.StatusNoContent, "")
	check("/admin", token, http.StatusNoContent, "")
	require.NoError(t, client.User.UpdateOneID(u.ID).SetRole(service.RoleUser).Exec(ctx))
	check("/admin", token, http.StatusForbidden, "FORBIDDEN")
	require.NoError(t, client.User.UpdateOneID(u.ID).SetStatus(service.StatusDisabled).Exec(ctx))
	check("/self", token, http.StatusUnauthorized, "USER_INACTIVE")
	require.NoError(t, client.User.UpdateOneID(u.ID).SetStatus(service.StatusActive).SetPasswordHash("changed").Exec(ctx))
	check("/self", token, http.StatusUnauthorized, "TOKEN_REVOKED")
	token = issue()
	require.NoError(t, client.User.UpdateOneID(u.ID).SetEmail("new-"+strings.ToLower(u.Email)).Exec(ctx))
	check("/self", token, http.StatusUnauthorized, "TOKEN_REVOKED")
	token = issue()
	require.NoError(t, client.User.DeleteOneID(u.ID).Exec(ctx))
	check("/self", token, http.StatusUnauthorized, "USER_NOT_FOUND")
}
