//go:build unit

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

type batchLimitsUserRepoStub struct {
	*userRepoStub
	calls         int
	userIDs       []int64
	concurrency   *int
	rpmLimit      *int
	requestUpload *int
	userUpload    *int
	affected      int
	err           error
}

func (s *batchLimitsUserRepoStub) BatchUpdateLimits(_ context.Context, userIDs []int64, limits UserLimitUpdates) (int, error) {
	s.calls++
	s.userIDs = append([]int64(nil), userIDs...)
	s.concurrency = cloneBatchLimitValue(limits.Concurrency)
	s.rpmLimit = cloneBatchLimitValue(limits.RPMLimit)
	s.requestUpload = cloneBatchLimitValue(limits.RequestUploadMbps)
	s.userUpload = cloneBatchLimitValue(limits.UserUploadMbps)
	return s.affected, s.err
}

func cloneBatchLimitValue(value *int) *int {
	if value == nil {
		return nil
	}
	cloned := *value
	return &cloned
}

func TestAdminServiceBatchUpdateLimitsPassesOnlyProvidedFields(t *testing.T) {
	concurrency := 0
	repo := &batchLimitsUserRepoStub{
		userRepoStub: &userRepoStub{},
		affected:     2,
	}
	invalidator := &authCacheInvalidatorStub{}
	service := &adminServiceImpl{userRepo: repo, authCacheInvalidator: invalidator}

	affected, err := service.BatchUpdateLimits(
		context.Background(),
		[]int64{3, 0, 3, 7, -1},
		UserLimitUpdates{Concurrency: &concurrency},
	)

	require.NoError(t, err)
	require.Equal(t, 2, affected)
	require.Equal(t, []int64{3, 7}, repo.userIDs)
	require.Equal(t, pointerToInt(0), repo.concurrency)
	require.Nil(t, repo.rpmLimit)
	require.Equal(t, []int64{3, 7}, invalidator.userIDs)
}

func TestAdminServiceBatchUploadLimitsDeduplicateUsersAndInvalidateKeys(t *testing.T) {
	for _, limits := range []UserLimitUpdates{
		{RequestUploadMbps: pointerToInt(4)},
		{UserUploadMbps: pointerToInt(20)},
		{RequestUploadMbps: pointerToInt(4), UserUploadMbps: pointerToInt(20)},
	} {
		repo := &batchLimitsUserRepoStub{userRepoStub: &userRepoStub{}, affected: 2}
		invalidator := &authCacheInvalidatorStub{}
		admin := &adminServiceImpl{userRepo: repo, authCacheInvalidator: invalidator}
		affected, err := admin.BatchUpdateLimits(context.Background(), []int64{7, 12, 7, 0}, limits)
		require.NoError(t, err)
		require.Equal(t, 2, affected)
		require.Equal(t, []int64{7, 12}, repo.userIDs)
		require.Equal(t, repo.userIDs, invalidator.userIDs)
		require.Nil(t, repo.concurrency)
		require.Nil(t, repo.rpmLimit)
		require.Equal(t, limits.RequestUploadMbps, repo.requestUpload)
		require.Equal(t, limits.UserUploadMbps, repo.userUpload)
	}
}

func TestAdminServiceBatchUpdateLimitsDoesNotInvalidateCacheOnRepositoryError(t *testing.T) {
	rpmLimit := 60
	repo := &batchLimitsUserRepoStub{
		userRepoStub: &userRepoStub{},
		err:          errors.New("database unavailable"),
	}
	invalidator := &authCacheInvalidatorStub{}
	service := &adminServiceImpl{userRepo: repo, authCacheInvalidator: invalidator}

	affected, err := service.BatchUpdateLimits(context.Background(), []int64{1, 2}, UserLimitUpdates{RPMLimit: &rpmLimit})

	require.EqualError(t, err, "database unavailable")
	require.Zero(t, affected)
	require.Empty(t, invalidator.userIDs)
}

func TestAdminServiceBatchUpdateLimitsRequiresAField(t *testing.T) {
	repo := &batchLimitsUserRepoStub{userRepoStub: &userRepoStub{}}
	service := &adminServiceImpl{userRepo: repo, authCacheInvalidator: &authCacheInvalidatorStub{}}

	affected, err := service.BatchUpdateLimits(context.Background(), []int64{1}, UserLimitUpdates{})

	require.Error(t, err)
	require.Zero(t, affected)
	require.Zero(t, repo.calls)
}

func pointerToInt(value int) *int {
	return &value
}
