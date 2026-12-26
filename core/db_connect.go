//go:build !no_default_driver

package core

import (
	"github.com/pocketbase/dbx"
	_ "modernc.org/sqlite"
)

func DefaultDBConnect(dbPath string) (*dbx.DB, error) {
	// Note: the busy_timeout pragma must be first because
	// the connection needs to be set to block on busy before WAL mode
	// is set in case it hasn't been already set by another connection.
	// cache_size 是每个 SQLite 连接各自的页缓存上限。默认 -32000（32MB）在
	// 8 路并发查询（如 dashboard 统计）时会同时占约 256MB，小内存机器容易
	// 在启动预热时冲高；-8000（8MB）足够覆盖常规索引查询，同时把峰值压到约 1/4。
	pragmas := "?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_pragma=journal_size_limit(200000000)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(ON)&_pragma=temp_store(MEMORY)&_pragma=cache_size(-8000)"

	db, err := dbx.Open("sqlite", dbPath+pragmas)
	if err != nil {
		return nil, err
	}

	return db, nil
}
