package berkeleydb_storage

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestBdbOptionsCheck 校验必填项（不需要真实数据库）。
func TestBdbOptionsCheck(t *testing.T) {
	assert.Error(t, NewBerkeleyDBStorageOptions().Check(), "缺少路径应报错")
	o := NewBerkeleyDBStorageOptions().SetPath("/tmp/x.db")
	require.NoError(t, o.Check())
	assert.Equal(t, DefaultBucket, o.Bucket)
}

// TestBdbOpenCreatesFile 验证打开会创建数据库文件并可用。
func TestBdbOpenCreatesFile(t *testing.T) {
	p := filepath.Join(t.TempDir(), "x.db")
	s, err := NewBerkeleyDBStorage(context.Background(), NewBerkeleyDBStorageOptions().SetPath(p))
	require.NoError(t, err)
	assert.NoError(t, s.Init(context.Background()))
	assert.NoError(t, s.Close(context.Background()))
	assert.FileExists(t, p)
}
