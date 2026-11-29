//go:build unit

package service

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOpsConcurrencyIncludesUsersUploadingBeforeAdmission(t *testing.T) {
	repo := &userRepoStubForListUsers{users: []User{
		{ID: 11, Email: "upload@example.org", Username: "uploader", Concurrency: 8},
		{ID: 12, Concurrency: 2}, {ID: 13, Concurrency: 3}, {ID: 14},
	}}
	cache := &stubConcurrencyCacheForTest{usersLoadBatch: map[int64]*UserLoadInfo{
		12: {CurrentConcurrency: 1}, 13: {WaitingCount: 1},
	}}
	svc := &OpsService{userRepo: repo, concurrencyService: NewConcurrencyService(cache)}
	rows, _, err := svc.GetUserConcurrencyStats(t.Context(), map[int64]float64{11: 0.002, 14: 0, 99: 10})
	require.NoError(t, err)
	require.Len(t, rows, 3)
	require.Equal(t, &UserConcurrencyInfo{UserID: 11, UserEmail: "upload@example.org", Username: "uploader", MaxCapacity: 8}, rows[11])
	require.EqualValues(t, 1, rows[12].CurrentInUse)
	require.EqualValues(t, 1, rows[13].WaitingInQueue)
	require.NotContains(t, rows, int64(14))
	require.NotContains(t, rows, int64(99), "a speed sample cannot add a user outside the active user list")

	rows, _, err = svc.GetUserConcurrencyStats(t.Context(), nil)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.NotContains(t, rows, int64(11))
}
