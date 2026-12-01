package repository

import (
	"context"
	"testing"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	"github.com/DATA-DOG/go-sqlmock"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestFilterSchedulerExtraCacheCreationSimulation(t *testing.T) {
	in := map[string]any{service.OpenAISimulateCacheCreationExtraKey: true, service.OpenAISimulateCacheCreationKeepInputExtraKey: 0}
	require.Equal(t, in, filterSchedulerExtra(in))
}

func TestUpdateCodexUsageSnapshotCacheSimulation(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	t.Cleanup(func() { _ = client.Close() })
	r := newAccountRepositoryWithSQL(client, db, nil)
	const enabled = service.OpenAISimulateCacheCreationExtraKey
	const keep = service.OpenAISimulateCacheCreationKeepInputExtraKey
	for _, tc := range []struct {
		key   string
		value any
	}{
		{enabled, "true"}, {enabled, nil}, {keep, -1}, {keep, 1025}, {keep, 3.5}, {keep, "3"}, {keep, nil},
	} {
		applied, err := r.UpdateCodexUsageSnapshot(context.Background(), 27, map[string]any{"codex_5h_used_percent": 20, tc.key: tc.value})
		require.ErrorContains(t, err, tc.key)
		require.False(t, applied)
	}
	mock.ExpectBegin()
	mock.ExpectQuery("UPDATE accounts AS a").WithArgs(`{"openai_simulate_cache_creation":true,"openai_simulate_cache_creation_keep_input":5}`, sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), sqlmock.AnyArg(), int64(27)).WillReturnRows(sqlmock.NewRows([]string{"applied"}).AddRow(true))
	mock.ExpectExec("INSERT INTO scheduler_outbox").WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()
	applied, err := r.UpdateCodexUsageSnapshot(context.Background(), 27, map[string]any{"codex_5h_used_percent": 20, enabled: true, keep: 5})
	require.NoError(t, err)
	require.True(t, applied)
	require.NoError(t, mock.ExpectationsWereMet())
}
