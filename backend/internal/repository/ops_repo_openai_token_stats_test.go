package repository

import (
	"context"
	"database/sql/driver"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/Wei-Shaw/sub2api/migrations"
	"github.com/stretchr/testify/require"
)

var openAITokenStatsColumns = []string{
	"model",
	"request_count",
	"avg_tokens_per_sec",
	"avg_first_token_ms",
	"total_output_tokens",
	"avg_duration_ms",
	"requests_with_first_token",
	"total_count",
}

func TestOpsRepositoryGetOpenAITokenStats_PlatformScope(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	groupID := int64(9)
	tests := []struct {
		name     string
		platform string
		groupID  *int64
		models   []string
	}{
		{name: "all platforms", models: []string{"claude-sonnet-4", "deepseek-chat", "gemini-2.5-pro", "gpt-4o", "o3"}},
		{name: "anthropic group", platform: "anthropic", groupID: &groupID, models: []string{"claude-sonnet-4"}},
		{name: "gemini", platform: "gemini", models: []string{"gemini-2.5-pro"}},
		{name: "openai reasoning model", platform: "openai", models: []string{"o3"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock := newSQLMock(t)
			repo := &opsRepository{db: db}
			filter := &service.OpsOpenAITokenStatsFilter{
				TimeRange: "1h",
				StartTime: start,
				EndTime:   end,
				Platform:  tt.platform,
				GroupID:   tt.groupID,
				TopN:      20,
			}

			// Match the complete filtering clause in the single query so an implicit
			// model restriction cannot silently narrow the selected platform scope.
			where := "WHERE ul.created_at >= $1 AND ul.created_at < $2"
			args := []driver.Value{start, end}
			if tt.groupID != nil {
				where += " AND ul.group_id = $3"
				args = append(args, *tt.groupID)
			}
			if tt.platform != "" {
				placeholder := "$3"
				if tt.groupID != nil {
					placeholder = "$4"
				}
				where += " AND COALESCE(NULLIF(g.platform,''), a.platform) = " + placeholder
				args = append(args, tt.platform)
			}
			queryPattern := regexp.QuoteMeta(where) + `\s+GROUP BY ul.model\s+\),\s+paged AS \([\s\S]+FROM \(SELECT COUNT\(\*\)::bigint AS total_count FROM stats\) t\s+LEFT JOIN paged p ON TRUE`

			rows := sqlmock.NewRows(openAITokenStatsColumns)
			for _, model := range tt.models {
				rows.AddRow(model, int64(2), 10.0, 100.0, int64(20), int64(1000), int64(2), int64(len(tt.models)))
			}
			mock.ExpectQuery(queryPattern).
				WithArgs(append(args, 20)...).
				WillReturnRows(rows)

			resp, err := repo.GetOpenAITokenStats(context.Background(), filter)
			require.NoError(t, err)
			require.Equal(t, tt.platform, resp.Platform)
			require.Equal(t, tt.groupID, resp.GroupID)
			require.Equal(t, int64(len(tt.models)), resp.Total)
			require.Len(t, resp.Items, len(tt.models))
			for i, model := range tt.models {
				require.Equal(t, model, resp.Items[i].Model)
			}
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestOpsRepositoryGetOpenAITokenStats_PaginationMode(t *testing.T) {
	db, mock := newSQLMock(t)
	repo := &opsRepository{db: db}

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	end := start.Add(24 * time.Hour)
	groupID := int64(9)

	filter := &service.OpsOpenAITokenStatsFilter{
		TimeRange: "1d",
		StartTime: start,
		EndTime:   end,
		Platform:  " OpenAI ",
		GroupID:   &groupID,
		Page:      2,
		PageSize:  10,
	}

	rows := sqlmock.NewRows(openAITokenStatsColumns).
		AddRow("gpt-4o-mini", int64(20), 21.56, 120.34, int64(3000), int64(850), int64(18), int64(12)).
		AddRow("gpt-4.1", int64(20), 10.2, 240.0, int64(2500), int64(900), int64(20), int64(12))

	mock.ExpectQuery(`ORDER BY request_count DESC, model ASC\s+LIMIT \$5 OFFSET \$6\s+\)\s+SELECT[\s\S]+FROM \(SELECT COUNT\(\*\)::bigint AS total_count FROM stats\) t\s+LEFT JOIN paged p ON TRUE`).
		WithArgs(start, end, groupID, "openai", 10, 10).
		WillReturnRows(rows)

	resp, err := repo.GetOpenAITokenStats(context.Background(), filter)
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, int64(12), resp.Total)
	require.Equal(t, 2, resp.Page)
	require.Equal(t, 10, resp.PageSize)
	require.Nil(t, resp.TopN)
	require.Equal(t, "openai", resp.Platform)
	require.NotNil(t, resp.GroupID)
	require.Equal(t, groupID, *resp.GroupID)
	require.Len(t, resp.Items, 2)
	require.Equal(t, "gpt-4o-mini", resp.Items[0].Model)
	require.NotNil(t, resp.Items[0].AvgTokensPerSec)
	require.InDelta(t, 21.56, *resp.Items[0].AvgTokensPerSec, 0.0001)
	require.NotNil(t, resp.Items[0].AvgFirstTokenMs)
	require.InDelta(t, 120.34, *resp.Items[0].AvgFirstTokenMs, 0.0001)

	require.NoError(t, mock.ExpectationsWereMet())
}

func TestOpsRepositoryGetOpenAITokenStats_TopNMode(t *testing.T) {
	db, mock := newSQLMock(t)
	repo := &opsRepository{db: db}

	start := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	filter := &service.OpsOpenAITokenStatsFilter{
		TimeRange: "1h",
		StartTime: start,
		EndTime:   end,
		TopN:      5,
	}

	rows := sqlmock.NewRows(openAITokenStatsColumns).
		AddRow("gpt-4o", int64(5), nil, nil, int64(0), int64(0), int64(0), int64(12))

	mock.ExpectQuery(`ORDER BY request_count DESC, model ASC\s+LIMIT \$3\s+\)\s+SELECT[\s\S]+t\.total_count`).
		WithArgs(start, end, 5).
		WillReturnRows(rows)

	resp, err := repo.GetOpenAITokenStats(context.Background(), filter)
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, int64(12), resp.Total)
	require.NotNil(t, resp.TopN)
	require.Equal(t, 5, *resp.TopN)
	require.Equal(t, 0, resp.Page)
	require.Equal(t, 0, resp.PageSize)
	require.Len(t, resp.Items, 1)
	require.Nil(t, resp.Items[0].AvgTokensPerSec)
	require.Nil(t, resp.Items[0].AvgFirstTokenMs)

	require.NoError(t, mock.ExpectationsWereMet())
}

func TestOpsRepositoryGetOpenAITokenStats_EmptyResult(t *testing.T) {
	start := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	end := start.Add(30 * time.Minute)

	t.Run("sentinel row with zero total", func(t *testing.T) {
		db, mock := newSQLMock(t)
		repo := &opsRepository{db: db}
		filter := &service.OpsOpenAITokenStatsFilter{
			TimeRange: "30m",
			StartTime: start,
			EndTime:   end,
			Page:      1,
			PageSize:  20,
		}

		mock.ExpectQuery(`ORDER BY request_count DESC, model ASC\s+LIMIT \$3 OFFSET \$4`).
			WithArgs(start, end, 20, 0).
			WillReturnRows(sqlmock.NewRows(openAITokenStatsColumns).
				AddRow(nil, nil, nil, nil, nil, nil, nil, int64(0)))

		resp, err := repo.GetOpenAITokenStats(context.Background(), filter)
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Equal(t, int64(0), resp.Total)
		require.NotNil(t, resp.Items)
		require.Len(t, resp.Items, 0)
		require.Equal(t, 1, resp.Page)
		require.Equal(t, 20, resp.PageSize)

		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("zero rows returned defensively", func(t *testing.T) {
		db, mock := newSQLMock(t)
		repo := &opsRepository{db: db}
		filter := &service.OpsOpenAITokenStatsFilter{
			TimeRange: "30m",
			StartTime: start,
			EndTime:   end,
			Page:      1,
			PageSize:  20,
		}

		mock.ExpectQuery(`ORDER BY request_count DESC, model ASC\s+LIMIT \$3 OFFSET \$4`).
			WithArgs(start, end, 20, 0).
			WillReturnRows(sqlmock.NewRows(openAITokenStatsColumns))

		resp, err := repo.GetOpenAITokenStats(context.Background(), filter)
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Equal(t, int64(0), resp.Total)
		require.NotNil(t, resp.Items)
		require.Len(t, resp.Items, 0)

		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestOpsRepositoryGetOpenAITokenStats_PageBeyondTotal(t *testing.T) {
	db, mock := newSQLMock(t)
	repo := &opsRepository{db: db}

	start := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	end := start.Add(24 * time.Hour)
	filter := &service.OpsOpenAITokenStatsFilter{
		TimeRange: "1d",
		StartTime: start,
		EndTime:   end,
		Page:      5,
		PageSize:  20,
	}

	// When OFFSET (80) >= total (15), LEFT JOIN paged p ON TRUE produces a single
	// sentinel row carrying accurate total_count=15 and NULL paged columns.
	mock.ExpectQuery(`ORDER BY request_count DESC, model ASC\s+LIMIT \$3 OFFSET \$4`).
		WithArgs(start, end, 20, 80).
		WillReturnRows(sqlmock.NewRows(openAITokenStatsColumns).
			AddRow(nil, nil, nil, nil, nil, nil, nil, int64(15)))

	resp, err := repo.GetOpenAITokenStats(context.Background(), filter)
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Equal(t, int64(15), resp.Total)
	require.NotNil(t, resp.Items)
	require.Len(t, resp.Items, 0)
	require.Equal(t, 5, resp.Page)
	require.Equal(t, 20, resp.PageSize)

	require.NoError(t, mock.ExpectationsWereMet())
}

func TestOpsRepositoryGetOpenAITokenStats_ValidationErrors(t *testing.T) {
	db, _ := newSQLMock(t)
	repo := &opsRepository{db: db}
	now := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)

	_, err := (&opsRepository{}).GetOpenAITokenStats(context.Background(), &service.OpsOpenAITokenStatsFilter{
		StartTime: now.Add(-time.Hour),
		EndTime:   now,
	})
	require.Error(t, err)

	_, err = repo.GetOpenAITokenStats(context.Background(), nil)
	require.Error(t, err)

	_, err = repo.GetOpenAITokenStats(context.Background(), &service.OpsOpenAITokenStatsFilter{
		EndTime: now,
	})
	require.Error(t, err)

	_, err = repo.GetOpenAITokenStats(context.Background(), &service.OpsOpenAITokenStatsFilter{
		StartTime: now,
		EndTime:   now.Add(-time.Minute),
	})
	require.Error(t, err)
}

func TestOpsOpenAITokenStatsCoveringIndexMigration(t *testing.T) {
	const filename = "265_add_usage_logs_openai_token_stats_index_notx.sql"
	contentBytes, err := migrations.FS.ReadFile(filename)
	require.NoError(t, err)

	content := string(contentBytes)
	nonTx, err := validateMigrationExecutionMode(filename, content)
	require.NoError(t, err)
	require.True(t, nonTx)

	normalized := strings.Join(strings.Fields(content), " ")
	require.Contains(t, normalized, "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_usage_logs_created_model_token_stats")
	require.Contains(t, normalized, "ON usage_logs (created_at, model)")
	require.Contains(t, normalized, "INCLUDE (output_tokens, duration_ms, first_token_ms)")
}
