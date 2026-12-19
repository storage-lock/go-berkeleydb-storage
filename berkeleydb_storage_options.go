package berkeleydb_storage

import (
	"errors"

	"github.com/storage-lock/go-storage"
)

// BerkeleyDBStorageOptions 配置嵌入式 B+ 树存储。
type BerkeleyDBStorageOptions struct {
	// Path 数据库文件路径。相对路径相对于进程工作目录。
	Path string
	// Bucket 存放锁记录的 bucket 名。
	Bucket string
	// TimeProvider 可信时间源。
	//
	// 嵌入式数据库没有服务端时钟，不注入就没有可靠时间（上层会拒绝建锁）。
	TimeProvider storage.TimeProvider
}

// NewBerkeleyDBStorageOptions 创建带默认值的配置。
func NewBerkeleyDBStorageOptions() *BerkeleyDBStorageOptions {
	return &BerkeleyDBStorageOptions{Bucket: DefaultBucket}
}

func (x *BerkeleyDBStorageOptions) SetPath(v string) *BerkeleyDBStorageOptions {
	x.Path = v
	return x
}

func (x *BerkeleyDBStorageOptions) SetBucket(v string) *BerkeleyDBStorageOptions {
	x.Bucket = v
	return x
}

func (x *BerkeleyDBStorageOptions) SetTimeProvider(p storage.TimeProvider) *BerkeleyDBStorageOptions {
	x.TimeProvider = p
	return x
}

func (x *BerkeleyDBStorageOptions) Check() error {
	if x.Path == "" {
		return errors.New("berkeleydb: Path is required")
	}
	if x.Bucket == "" {
		x.Bucket = DefaultBucket
	}
	return nil
}
