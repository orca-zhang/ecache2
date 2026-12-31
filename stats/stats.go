package stats

import (
	"fmt"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/orca-zhang/ecache2"
)

const stripeCount = 64

type statsStripe struct {
	counts [7]uint64
	_      [8]byte // pad to 64 bytes (1 cache line) to eliminate cross-core false sharing
}

type stripedPool struct {
	stripes [stripeCount]statsStripe
}

var (
	pools sync.Map // pool string -> *stripedPool
	m     sync.Map // pool string -> *StatsNode (refreshed on Stats())
)

type StatsNode struct {
	// don't reorder them or add field between them
	Evicted, Updated, Added, GetMiss, GetHit, DelMiss, DelHit uint64
}

// HitRate returns the cache hit ratio in [0.0, 1.0].
func (s *StatsNode) HitRate() float64 {
	if s.GetHit == 0 && s.GetMiss == 0 {
		return 0.0
	}
	return float64(s.GetHit) / float64(s.GetHit+s.GetMiss)
}

func stripeIdxString(key string) uint64 {
	n := len(key)
	if n == 0 {
		return 0
	}
	h := uint64(key[0]) ^ (uint64(key[n-1]) << 8) ^ (uint64(key[n>>1]) << 16) ^ (uint64(n) << 24)
	return (h * 0x9e3779b97f4a7c15) >> 58
}

func makeStripeIndex[K ecache2.Hashable]() func(K) uint64 {
	var zero K
	switch any(zero).(type) {
	case string:
		return func(k K) uint64 { return stripeIdxString(*(*string)(unsafe.Pointer(&k))) }
	case int64:
		return func(k K) uint64 { return (uint64(*(*int64)(unsafe.Pointer(&k))) * 0x9e3779b97f4a7c15) >> 58 }
	case int32:
		return func(k K) uint64 { return (uint64(*(*int32)(unsafe.Pointer(&k))) * 0x9e3779b97f4a7c15) >> 58 }
	case int:
		return func(k K) uint64 { return (uint64(*(*int)(unsafe.Pointer(&k))) * 0x9e3779b97f4a7c15) >> 58 }
	case uint64:
		return func(k K) uint64 { return (*(*uint64)(unsafe.Pointer(&k)) * 0x9e3779b97f4a7c15) >> 58 }
	case uint32:
		return func(k K) uint64 { return (uint64(*(*uint32)(unsafe.Pointer(&k))) * 0x9e3779b97f4a7c15) >> 58 }
	case uint:
		return func(k K) uint64 { return (uint64(*(*uint)(unsafe.Pointer(&k))) * 0x9e3779b97f4a7c15) >> 58 }
	case [2]int64:
		return func(k K) uint64 {
			p := *(*[2]int64)(unsafe.Pointer(&k))
			return ((uint64(p[0])*0x9e3779b97f4a7c15 ^ uint64(p[1])) * 0xbf58476d1ce4e5b9) >> 58
		}
	default:
		return func(k K) uint64 { return stripeIdxString(fmt.Sprint(k)) }
	}
}

func getOrCreatePool(pool string) *stripedPool {
	m.LoadOrStore(pool, &StatsNode{})
	if v, ok := pools.Load(pool); ok {
		return v.(*stripedPool)
	}
	v, _ := pools.LoadOrStore(pool, &stripedPool{})
	return v.(*stripedPool)
}

// BindGeneric attaches striped atomic metrics to any typed ecache2.Cache[K].
func BindGeneric[K ecache2.Hashable](pool string, caches ...*ecache2.Cache[K]) error {
	sp := getOrCreatePool(pool)
	idxFn := makeStripeIndex[K]()
	for _, c := range caches {
		c.Inspect(func(action int, key K, _ *interface{}, _ []byte, status int) {
			slot := status + action*2 - 1
			if uint(slot) < 7 {
				atomic.AddUint64(&sp.stripes[idxFn(key)].counts[slot], 1)
			}
		})
	}
	return nil
}

// Bind attaches striped atomic metrics to string-keyed ecache2 caches.
// `pool` classifies instances that store the same logical category.
func Bind(pool string, caches ...*ecache2.Cache[string]) error {
	sp := getOrCreatePool(pool)
	for _, c := range caches {
		c.Inspect(func(action int, key string, _ *interface{}, _ []byte, status int) {
			slot := status + action*2 - 1
			if uint(slot) < 7 {
				atomic.AddUint64(&sp.stripes[stripeIdxString(key)].counts[slot], 1)
			}
		})
	}
	return nil
}

// Stats aggregates all per-stripe counters into immutable *StatsNode snapshots.
//
// `k` is category (string), `v` is `*stats.StatsNode`:
//
//	stats.Stats().Range(func(k, v interface{}) bool {
//	    fmt.Println("stats:", k, v)
//	    return true
//	})
func Stats() *sync.Map {
	pools.Range(func(k, v interface{}) bool {
		sp := v.(*stripedPool)
		var agg StatsNode
		for i := range sp.stripes {
			agg.Evicted += atomic.LoadUint64(&sp.stripes[i].counts[0])
			agg.Updated += atomic.LoadUint64(&sp.stripes[i].counts[1])
			agg.Added += atomic.LoadUint64(&sp.stripes[i].counts[2])
			agg.GetMiss += atomic.LoadUint64(&sp.stripes[i].counts[3])
			agg.GetHit += atomic.LoadUint64(&sp.stripes[i].counts[4])
			agg.DelMiss += atomic.LoadUint64(&sp.stripes[i].counts[5])
			agg.DelHit += atomic.LoadUint64(&sp.stripes[i].counts[6])
		}
		m.Store(k, &agg)
		return true
	})
	return &m
}
