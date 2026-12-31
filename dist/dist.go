package dist

import (
	"log"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/orca-zhang/ecache2"
)

const topic = "orca-zhang/ecache2"

// RedisCli interface used by the `dist` component.
type RedisCli interface {
	// OK reports whether the redis client is ready.
	OK() bool
	// Pub publishes a payload to channel.
	Pub(channel, payload string) error
	// Sub subscribes to channel; callback invalidates local caches.
	Sub(channel string, callback func(payload string)) error
}

type cliBox struct {
	cli RedisCli
}

type deleter interface {
	delStr(key string)
}

type stringCacheDeleter struct {
	c *ecache2.Cache[string]
}

func (d stringCacheDeleter) delStr(key string) { d.c.Del(key) }

type int64CacheDeleter struct {
	c *ecache2.Cache[int64]
}

func (d int64CacheDeleter) delStr(key string) {
	if k, err := strconv.ParseInt(key, 10, 64); err == nil {
		d.c.Del(k)
	}
}

var (
	redisCliVal atomic.Value // stores cliBox
	initMu      sync.Mutex
	initGen     uint64
	bindMu      sync.Mutex
	m           sync.Map // pool string -> []deleter (copy-on-write)
)

func loadCli() RedisCli {
	if v := redisCliVal.Load(); v != nil {
		return v.(cliBox).cli
	}
	return nil
}

func delAll(pool, key string) {
	if v, ok := m.Load(pool); ok {
		for _, d := range v.([]deleter) {
			d.delStr(key)
		}
	}
}

// Init configures the `dist` component with a Redis client.
func Init(r RedisCli) {
	initMu.Lock()
	if loadCli() == r {
		initMu.Unlock()
		return
	}
	redisCliVal.Store(cliBox{cli: r})
	gen := atomic.AddUint64(&initGen, 1)
	initMu.Unlock()

	if r == nil {
		return
	}

	go func() {
		defer func() {
			if err := recover(); err != nil {
				log.Println(err)
				debug.PrintStack()
			}
		}()

		for atomic.LoadUint64(&initGen) == gen {
			for !r.OK() {
				if atomic.LoadUint64(&initGen) != gen {
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
			if err := r.Sub(topic, func(payload string) {
				if pool, key, ok := strings.Cut(payload, ":"); ok {
					delAll(pool, key)
				}
			}); err != nil && atomic.LoadUint64(&initGen) == gen {
				time.Sleep(10 * time.Millisecond)
			}
		}
	}()
}

func bindDeleters(pool string, ds ...deleter) {
	bindMu.Lock()
	defer bindMu.Unlock()
	var old []deleter
	if v, ok := m.Load(pool); ok {
		old = v.([]deleter)
	}
	next := make([]deleter, len(old)+len(ds))
	copy(next, old)
	copy(next[len(old):], ds)
	m.Store(pool, next)
}

// Bind enables distributed invalidation for string-keyed caches in `pool`.
func Bind(pool string, caches ...*ecache2.Cache[string]) error {
	ds := make([]deleter, len(caches))
	for i, c := range caches {
		ds[i] = stringCacheDeleter{c: c}
	}
	bindDeleters(pool, ds...)
	return nil
}

// BindInt64 enables distributed invalidation for int64-keyed caches in `pool`.
// Keys published via OnDel(pool, strconv.FormatInt(k, 10)) are parsed and evicted.
func BindInt64(pool string, caches ...*ecache2.Cache[int64]) error {
	ds := make([]deleter, len(caches))
	for i, c := range caches {
		ds[i] = int64CacheDeleter{c: c}
	}
	bindDeleters(pool, ds...)
	return nil
}

// OnDel deletes `key` in `pool` across all nodes, falling back to local deletion on error.
func OnDel(pool, key string) error {
	if r := loadCli(); r != nil && r.Pub(topic, pool+":"+key) == nil {
		return nil
	}
	delAll(pool, key)
	return nil
}
