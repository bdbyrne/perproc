package perproc

import (
	"sync"
	"testing"
)

func BenchmarkPerprocRWMutexRLock(b *testing.B) {
	var m RWMutex
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			l := m.RLock()
			l.RUnlock()
		}
	})
}

func BenchmarkPerprocPaddedRWMutexRLock(b *testing.B) {
	var m PaddedRWMutex
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			l := m.RLock()
			l.RUnlock()
		}
	})
}

func BenchmarkPerprocRWMutexContextRLock(b *testing.B) {
	var m RWMutexContext
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			l, err := m.RLock(b.Context())
			if err != nil {
				panic(err)
			}
			l.RUnlock()
		}
	})
}

func BenchmarkSyncRWMutexRLock(b *testing.B) {
	var m sync.RWMutex
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			m.RLock()
			m.RUnlock()
		}
	})
}
