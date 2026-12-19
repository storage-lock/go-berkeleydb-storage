package berkeleydb_storage

// 基于 bbolt 的语义验证。纯 Go 嵌入式，**无需外部服务**，可直接跑。
//
// 重点验证 CAS：Create/Update/Delete 的"比较+写"都在同一个 bbolt 写事务里完成。

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type testTime struct{}

func (testTime) GetTime(context.Context) (time.Time, error) { return time.Now().UTC(), nil }

func newTestStorage(t *testing.T) *BerkeleyDBStorage {
	t.Helper()
	s, err := NewBerkeleyDBStorage(context.Background(), NewBerkeleyDBStorageOptions().
		SetPath(filepath.Join(t.TempDir(), "locks.db")).
		SetTimeProvider(testTime{}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s
}

func TestBdbCapabilities(t *testing.T) {
	s := newTestStorage(t)
	assert.Contains(t, s.Capabilities(), storage.CapabilityCAS)
}

func TestBdbCreateIsExclusive(t *testing.T) {
	s := newTestStorage(t)
	ctx := context.Background()
	info := &storage.LockInformation{LockId: "k", OwnerId: "a", Version: 1}
	require.NoError(t, s.CreateWithVersion(ctx, "k", 1, info))
	assert.ErrorIs(t, s.CreateWithVersion(ctx, "k", 1, info), storage_lock.ErrLockAlreadyExists)
}

func TestBdbUpdateRequiresVersion(t *testing.T) {
	s := newTestStorage(t)
	ctx := context.Background()
	require.NoError(t, s.CreateWithVersion(ctx, "k", 1, &storage.LockInformation{LockId: "k", OwnerId: "a", Version: 1}))

	next := &storage.LockInformation{LockId: "k", OwnerId: "b", Version: 2}
	assert.ErrorIs(t, s.UpdateWithVersion(ctx, "k", 99, 100, next), storage_lock.ErrVersionMiss)
	require.NoError(t, s.UpdateWithVersion(ctx, "k", 1, 2, next))

	raw, err := s.Get(ctx, "k")
	require.NoError(t, err)
	assert.Contains(t, raw, `"owner_id":"b"`)
}

func TestBdbDeleteRequiresVersion(t *testing.T) {
	s := newTestStorage(t)
	ctx := context.Background()
	require.NoError(t, s.CreateWithVersion(ctx, "k", 1, &storage.LockInformation{LockId: "k", OwnerId: "a", Version: 1}))

	assert.ErrorIs(t, s.DeleteWithVersion(ctx, "k", 99, nil), storage_lock.ErrVersionMiss)
	require.NoError(t, s.DeleteWithVersion(ctx, "k", 1, nil))
	_, err := s.Get(ctx, "k")
	assert.ErrorIs(t, err, storage_lock.ErrLockNotFound)
}

func TestBdbGetMissing(t *testing.T) {
	s := newTestStorage(t)
	_, err := s.Get(context.Background(), "absent")
	assert.ErrorIs(t, err, storage_lock.ErrLockNotFound)
}

// TestBdbConcurrentCreateOnlyOneWins 验证并发创建只有一个成功。
func TestBdbConcurrentCreateOnlyOneWins(t *testing.T) {
	s := newTestStorage(t)
	ctx := context.Background()
	const n = 8
	results := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results <- s.CreateWithVersion(ctx, "race", 1, &storage.LockInformation{LockId: "race", OwnerId: "o", Version: 1})
		}()
	}
	wg.Wait()
	close(results)
	ok := 0
	for err := range results {
		if err == nil {
			ok++
		}
	}
	assert.Equal(t, 1, ok)
}

func TestBdbList(t *testing.T) {
	s := newTestStorage(t)
	ctx := context.Background()
	require.NoError(t, s.CreateWithVersion(ctx, "k", 1, &storage.LockInformation{LockId: "k", OwnerId: "a", Version: 1}))
	iter, err := s.List(ctx)
	require.NoError(t, err)
	count := 0
	for iter.Next() {
		count++
	}
	assert.Equal(t, 1, count)
}

// TestBdbGetTimeWithoutProvider 没有时间源时明确报错。
func TestBdbGetTimeWithoutProvider(t *testing.T) {
	s := &BerkeleyDBStorage{}
	_, err := s.GetTime(context.Background())
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "TimeProvider")
}
