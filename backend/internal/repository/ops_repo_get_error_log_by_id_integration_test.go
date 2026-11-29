//go:build integration

package repository

import (
	"context"
	"database/sql"
	"net/http"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/Wei-Shaw/sub2api/migrations"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestGetErrorLogByID_APIKeyPrefixAndUpstreamStatus(t *testing.T) {
	ctx := context.Background()
	_, _ = integrationDB.ExecContext(ctx, "TRUNCATE ops_error_logs RESTART IDENTITY CASCADE")
	repo := NewOpsRepository(integrationDB).(*opsRepository)

	var plainID int64
	err := integrationDB.QueryRowContext(ctx, `
		INSERT INTO ops_error_logs (
			error_phase, error_type, severity, status_code, created_at
		) VALUES (
			'upstream', 'upstream_error', 'error', 500, NOW()
		) RETURNING id`,
	).Scan(&plainID)
	require.NoError(t, err)

	plain, err := repo.GetErrorLogByID(ctx, plainID)
	require.NoError(t, err)
	require.Empty(t, plain.APIKeyPrefix)

	validID, err := repo.InsertErrorLog(ctx, &service.OpsInsertErrorLogInput{
		ErrorPhase:   "request",
		ErrorType:    "api_error",
		Severity:     "error",
		StatusCode:   402,
		CreatedAt:    time.Now(),
		APIKeyPrefix: "sk-valid",
	})
	require.NoError(t, err)

	valid, err := repo.GetErrorLogByID(ctx, validID)
	require.NoError(t, err)
	require.Equal(t, "sk-valid", valid.APIKeyPrefix)

	zero := 0
	credentialFailureID, err := repo.InsertErrorLog(ctx, &service.OpsInsertErrorLogInput{
		ErrorPhase:         "account_auth",
		ErrorType:          "upstream_error",
		Severity:           "error",
		StatusCode:         503,
		UpstreamStatusCode: &zero,
		CreatedAt:          time.Now(),
	})
	require.NoError(t, err)

	credentialFailure, err := repo.GetErrorLogByID(ctx, credentialFailureID)
	require.NoError(t, err)
	require.NotNil(t, credentialFailure.UpstreamStatusCode)
	require.Zero(t, *credentialFailure.UpstreamStatusCode)
}

func TestOpsErrorUploadProgressRoundTrip(t *testing.T) {
	ctx := t.Context()
	repo := NewOpsRepository(integrationDB)
	clientRequestID := uuid.NewString()
	t.Cleanup(func() {
		_, err := integrationDB.Exec("DELETE FROM ops_error_logs WHERE client_request_id = $1", clientRequestID)
		require.NoError(t, err)
	})
	newTimeout := func() *service.OpsInsertErrorLogInput {
		return &service.OpsInsertErrorLogInput{
			RequestID:       uuid.NewString(),
			ClientRequestID: clientRequestID,
			ErrorPhase:      "request",
			ErrorType:       "invalid_request_error",
			Severity:        "P2",
			StatusCode:      http.StatusRequestTimeout,
			ErrorMessage:    "Request body upload timed out",
			CreatedAt:       time.Now(),
		}
	}

	single := newTimeout()
	bytesRead, declaredLength := int64(1<<31+3), int64(1<<32+19)
	single.UploadBytesRead, single.UploadContentLength = &bytesRead, &declaredLength
	id, err := repo.InsertErrorLog(ctx, single)
	require.NoError(t, err)
	detail, err := repo.GetErrorLogByID(ctx, id)
	require.NoError(t, err)
	require.Equal(t, single.UploadBytesRead, detail.UploadBytesRead)
	require.Equal(t, single.UploadContentLength, detail.UploadContentLength)

	zero, size, partial := int64(0), int64(4096), int64(17)
	beforeFirstByte, streamed, upstream := newTimeout(), newTimeout(), newTimeout()
	beforeFirstByte.UploadBytesRead, beforeFirstByte.UploadContentLength = &zero, &size
	streamed.UploadBytesRead = &partial
	upstream.ErrorPhase, upstream.ErrorType, upstream.ErrorMessage = "upstream", "upstream_error", "Upstream request timed out"
	upstreamStatus := http.StatusRequestTimeout
	upstream.UpstreamStatusCode = &upstreamStatus
	batch := []*service.OpsInsertErrorLogInput{beforeFirstByte, streamed, upstream}
	count, err := repo.BatchInsertErrorLogs(ctx, batch)
	require.NoError(t, err)
	require.EqualValues(t, len(batch), count)
	for _, input := range batch {
		err := integrationDB.QueryRowContext(ctx, "SELECT id FROM ops_error_logs WHERE request_id = $1", input.RequestID).Scan(&id)
		require.NoError(t, err)
		detail, err := repo.GetErrorLogByID(ctx, id)
		require.NoError(t, err)
		require.Equal(t, input.UploadBytesRead, detail.UploadBytesRead)
		require.Equal(t, input.UploadContentLength, detail.UploadContentLength)
	}
}

func TestOpsErrorUploadProgressMigrationPreservesUnsampledEvents(t *testing.T) {
	ctx := t.Context()
	tx := testTx(t)
	_, err := tx.ExecContext(ctx, "CREATE TEMP TABLE ops_error_logs (id BIGINT PRIMARY KEY)")
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, "INSERT INTO ops_error_logs (id) VALUES (1)")
	require.NoError(t, err)
	migration, err := migrations.FS.ReadFile("264_ops_error_upload_progress.sql")
	require.NoError(t, err)
	for range 2 {
		_, err = tx.ExecContext(ctx, string(migration))
		require.NoError(t, err)
	}
	var received, expected sql.NullInt64
	err = tx.QueryRowContext(ctx, "SELECT upload_bytes_read, upload_content_length FROM ops_error_logs WHERE id = 1").Scan(&received, &expected)
	require.NoError(t, err)
	require.False(t, received.Valid)
	require.False(t, expected.Valid)
}
