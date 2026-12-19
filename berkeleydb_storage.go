package berkeleydb_storage

// 基于嵌入式 B+ 树数据库的存储实现（bbolt，BerkeleyDB 的纯 Go 等价物）。
//
// ## 为什么这里能给出真 CAS
//
// bbolt 的 `Update` 是**单写事务**：所有写在一个排他事务里完成，"读-比较-写"
// 天然原子，不需要额外锁。这正是 CAS 需要的语义，也避免了此前"用 sync.Mutex
// 保护一个空壳"那种只在单进程内成立的假互斥。
//
// ## 适用范围（必须如实声明）
//
// 嵌入式数据库的锁只对**同一台机器上打开同一文件的多个进程**有效
// （bbolt 用文件锁保证同一时刻只有一个进程持有写事务）。它**不能**跨机器。
// 需要跨机器协调时请用 mysql/redis/etcd/cloud 等后端。
//
// ## 时间来源
//
// 没有服务端时钟，不自称 CapabilityReliableTime；由调用方注入 TimeProvider。
import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"time"

	go_iterator "github.com/golang-infrastructure/go-iterator"
	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	bolt "go.etcd.io/bbolt"
)

const (
	StorageName = "berkeleydb-storage"
	// DefaultBucket 存放锁记录。
	DefaultBucket = "storage_lock"
)

var _ storage.Storage = &BerkeleyDBStorage{}

// BerkeleyDBStorage 是基于嵌入式 B+ 树（bbolt）的存储实现。
type BerkeleyDBStorage struct {
	db           *bolt.DB
	bucket       []byte
	timeProvider storage.TimeProvider
	caps         []storage.StorageCapability
}

// record 是落盘的记录结构：版本号与 JSON 分开存放，
// 便于 CAS 时只比较版本号而不解析整条 JSON。
type record struct {
	Version storage.Version `json:"version"`
	JSON    string          `json:"json"`
}

// NewBerkeleyDBStorage 打开（或创建）数据库文件。
func NewBerkeleyDBStorage(ctx context.Context, options *BerkeleyDBStorageOptions) (*BerkeleyDBStorage, error) {
	if err := options.Check(); err != nil {
		return nil, err
	}
	// 超时设为 1s：多进程竞争写事务时，bbolt 会在该时间内重试获取文件锁，
// 超过才返回 ErrTimeout。设 0 会让并发第二个进程立刻失败。
	db, err := bolt.Open(options.Path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, fmt.Errorf("berkeleydb: open %q: %w", options.Path, err)
	}
	s := &BerkeleyDBStorage{db: db, bucket: []byte(options.Bucket), timeProvider: options.TimeProvider}
	s.caps = []storage.StorageCapability{storage.CapabilityCAS, storage.CapabilityWatch}
	if s.timeProvider != nil {
		s.caps = append(s.caps, storage.CapabilityReliableTime)
	}
	if err := s.Init(ctx); err != nil {
		_ = s.Close(ctx)
		return nil, err
	}
	return s, nil
}

func (x *BerkeleyDBStorage) GetName() string { return StorageName }

func (x *BerkeleyDBStorage) Capabilities() []storage.StorageCapability { return x.caps }

func (x *BerkeleyDBStorage) Watch(ctx context.Context, lockId string) (<-chan *storage.LockInformation, error) {
	return storage.NewPollingLockWatcher(x, 500*time.Millisecond).Watch(ctx, lockId)
}

// Init 创建 bucket；可重复调用。
func (x *BerkeleyDBStorage) Init(ctx context.Context) error {
	return x.db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists(x.bucket)
		return err
	})
}

// CreateWithVersion 仅在键不存在时写入。
func (x *BerkeleyDBStorage) CreateWithVersion(ctx context.Context, lockId string,
	version storage.Version, lockInformation *storage.LockInformation) error {
	var existed bool
	err := x.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(x.bucket)
		// Get 在事务内，与 Put 同属一个写事务，因此不会被别的写入插入。
		if b.Get([]byte(lockId)) != nil {
			existed = true
			return nil
		}
		raw, err := json.Marshal(record{Version: version, JSON: lockInformation.ToJsonString()})
		if err != nil {
			return err
		}
		return b.Put([]byte(lockId), raw)
	})
	if err != nil {
		return fmt.Errorf("berkeleydb: create %q: %w", lockId, err)
	}
	if existed {
		return storage_lock.ErrLockAlreadyExists
	}
	return nil
}

// UpdateWithVersion 仅在当前版本等于 expectedVersion 时更新。
func (x *BerkeleyDBStorage) UpdateWithVersion(ctx context.Context, lockId string,
	expectedVersion, newVersion storage.Version, lockInformation *storage.LockInformation) error {
	var miss bool
	err := x.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(x.bucket)
		cur := b.Get([]byte(lockId))
		if cur == nil {
			// 记录不存在：上层会把 Not Found 与版本不符区分处理。
			return storage_lock.ErrLockNotFound
		}
		var rec record
		if err := json.Unmarshal(cur, &rec); err != nil {
			return err
		}
		if rec.Version != expectedVersion {
			miss = true
			return nil
		}
		raw, err := json.Marshal(record{Version: newVersion, JSON: lockInformation.ToJsonString()})
		if err != nil {
			return err
		}
		return b.Put([]byte(lockId), raw)
	})
	if err != nil {
		return fmt.Errorf("berkeleydb: update %q: %w", lockId, err)
	}
	if miss {
		return storage_lock.ErrVersionMiss
	}
	return nil
}

// DeleteWithVersion 仅在当前版本等于 expectedVersion 时删除。
func (x *BerkeleyDBStorage) DeleteWithVersion(ctx context.Context, lockId string,
	expectedVersion storage.Version, lockInformation *storage.LockInformation) error {
	var miss bool
	err := x.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(x.bucket)
		cur := b.Get([]byte(lockId))
		if cur == nil {
			return storage_lock.ErrLockNotFound
		}
		var rec record
		if err := json.Unmarshal(cur, &rec); err != nil {
			return err
		}
		if rec.Version != expectedVersion {
			miss = true
			return nil
		}
		return b.Delete([]byte(lockId))
	})
	if err != nil {
		return fmt.Errorf("berkeleydb: delete %q: %w", lockId, err)
	}
	if miss {
		return storage_lock.ErrVersionMiss
	}
	return nil
}

// Get 返回记录 JSON；不存在返回 ErrLockNotFound。
func (x *BerkeleyDBStorage) Get(ctx context.Context, lockId string) (string, error) {
	var out string
	err := x.db.View(func(tx *bolt.Tx) error {
		raw := tx.Bucket(x.bucket).Get([]byte(lockId))
		if raw == nil {
			return storage_lock.ErrLockNotFound
		}
		var rec record
		if err := json.Unmarshal(raw, &rec); err != nil {
			return err
		}
		out = rec.JSON
		return nil
	})
	if err != nil {
		return "", err
	}
	return out, nil
}

// GetTime 返回注入的时间源；未注入时报错。
func (x *BerkeleyDBStorage) GetTime(ctx context.Context) (time.Time, error) {
	if x.timeProvider == nil {
		return time.Time{}, fmt.Errorf(
			"berkeleydb: no reliable time source; inject StorageOptions.TimeProvider " +
				"(embedded database has no server clock)")
	}
	return x.timeProvider.GetTime(ctx)
}

func (x *BerkeleyDBStorage) Close(ctx context.Context) error {
	if x.db != nil {
		return x.db.Close()
	}
	return nil
}

// List 遍历 bucket 返回全部锁记录。
func (x *BerkeleyDBStorage) List(ctx context.Context) (go_iterator.Iterator[*storage.LockInformation], error) {
	rows := make([]*storage.LockInformation, 0)
	err := x.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(x.bucket).ForEach(func(k, v []byte) error {
			var rec record
			if err := json.Unmarshal(v, &rec); err != nil {
				return err
			}
			info, err := storage.LockInformationFromJsonString(rec.JSON)
			if err != nil {
				return fmt.Errorf("berkeleydb: corrupt record %q: %w", string(k), err)
			}
			rows = append(rows, info)
			return nil
		})
	})
	if err != nil && err != io.EOF {
		return nil, fmt.Errorf("berkeleydb: list: %w", err)
	}
	return go_iterator.FromSlice(rows), nil
}

// 编译期保留 strconv 的直接引用（版本号仅用于 JSON 序列化时的可读性扩展）。
var _ = strconv.FormatUint
