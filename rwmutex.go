package perproc

import (
	"context"
	"math"
	"math/rand/v2"
	"sync"

	"golang.org/x/sync/semaphore"
	"golang.org/x/sys/cpu"
)

//------------------------------------------------------------------------------

// RLock is a reader lock on a mutex that's unlocked via RUnlock.
type RLock interface {
	// RUnlock unlocks the mutex and should be called exactly once.
	RUnlock()
}

type rwMutexRLock sync.RWMutex

var _ RLock = (*rwMutexRLock)(nil)

// RUnlock releases the reader lock.
func (rl *rwMutexRLock) RUnlock() {
	(*sync.RWMutex)(rl).RUnlock()
}

// RWMutex is a reader/writer lock that's optimized for read-heavy workloads.
type RWMutex struct {
	// The per-processor mutexes, where readers lock their own processor
	// mutex and writers must lock all of them.
	value value[sync.RWMutex]
}

// Lock acquires a write lock on the mutex.
func (m *RWMutex) Lock() {
	m.value.lock()

	failed := make([]*sync.RWMutex, 0, valueShardsLenMax)
	for v := range m.value.all() {
		if !v.TryLock() {
			failed = append(failed, v)
		}
	}
	shuffleSlice(failed)
	for _, mutex := range failed {
		mutex.Lock()
	}
}

// Unlock releases the write lock acquired by Lock.
func (m *RWMutex) Unlock() {
	for v := range m.value.all() {
		v.Unlock()
	}
	m.value.unlock()
}

func (m *RWMutex) get() *sync.RWMutex {
	if mutex := m.value.tryGet(); mutex != nil {
		return mutex
	}
	return m.value.getSlow(func() *sync.RWMutex {
		return new(sync.RWMutex)
	})
}

// RLock acquires and returns a reader lock on the mutex.
//
// Note this is *not* safe for recursive read locking.
func (m *RWMutex) RLock() RLock {
	mutex := m.get()
	mutex.RLock()
	return (*rwMutexRLock)(mutex)
}

// RLocker returns a locker for acquiring a reader lock.
//
// Note this is *not* safe for recursive read locking.
func (m *RWMutex) RLocker() sync.Locker {
	return m.get().RLocker()
}

//------------------------------------------------------------------------------

// paddedRWMutex pads a sync.RWMutex to prevent false sharing.
type paddedRWMutex struct {
	_     cpu.CacheLinePad
	mutex sync.RWMutex
	_     cpu.CacheLinePad
}

// PaddedRWMutex is a reader/writer lock that's optimized for read-heavy
// workloads. It's identical to `RWMutex` except it pads the per-CPU value to
// ensure no false sharing of the cache line.
type PaddedRWMutex struct {
	// The per-processor mutexes, where readers lock their own processor
	// mutex and writers must lock all of them.
	value value[paddedRWMutex]
}

// Lock acquires a write lock on the mutex.
func (m *PaddedRWMutex) Lock() {
	m.value.lock()

	failed := make([]*sync.RWMutex, 0, valueShardsLenMax)
	for v := range m.value.all() {
		if !v.mutex.TryLock() {
			failed = append(failed, &v.mutex)
		}
	}
	shuffleSlice(failed)
	for _, mutex := range failed {
		mutex.Lock()
	}
}

// Unlock releases the write lock acquired by Lock.
func (m *PaddedRWMutex) Unlock() {
	for v := range m.value.all() {
		v.mutex.Unlock()
	}
	m.value.unlock()
}

func (m *PaddedRWMutex) get() *paddedRWMutex {
	if value := m.value.tryGet(); value != nil {
		return value
	}
	return m.value.getSlow(func() *paddedRWMutex {
		return new(paddedRWMutex)
	})
}

// RLock acquires and returns a reader lock on the mutex.
//
// Note this is *not* safe for recursive read locking.
func (m *PaddedRWMutex) RLock() RLock {
	mutex := &m.get().mutex
	mutex.RLock()
	return (*rwMutexRLock)(mutex)
}

// RLocker returns a locker for acquiring a reader lock.
//
// Note this is *not* safe for recursive read locking.
func (m *PaddedRWMutex) RLocker() sync.Locker {
	return m.get().mutex.RLocker()
}

//------------------------------------------------------------------------------

type rwMutexContextRLock semaphore.Weighted

// RUnlock releases the reader lock.
func (rl *rwMutexContextRLock) RUnlock() {
	(*semaphore.Weighted)(rl).Release(1)
}

var _ RLock = (*rwMutexContextRLock)(nil)

const rwMutexContextSemaValue = math.MaxInt64 / 2

// RWMutexContext is a reader/writer lock that's optimized for read-heavy
// workloads. It's like `RWMutex` but it also honors context timeout or
// cancellation when acquiring locks.
type RWMutexContext struct {
	value valueContext[semaphore.Weighted]
}

// Lock acquires a write lock on the mutex, returning `nil` on success or
// `ctx.Err()` on failure.
func (m *RWMutexContext) Lock(ctx context.Context) error {
	if err := m.value.lock(ctx); err != nil {
		return err
	}

	acquired := make([]*semaphore.Weighted, 0, valueShardsLenMax)
	failed := make([]*semaphore.Weighted, 0, valueShardsLenMax)
	for sema := range m.value.all() {
		if sema.TryAcquire(rwMutexContextSemaValue) {
			acquired = append(acquired, sema)
			continue
		}
		failed = append(failed, sema)
	}
	shuffleSlice(failed)
	for _, sema := range failed {
		if err := sema.Acquire(ctx, rwMutexContextSemaValue); err != nil {
			for _, rel := range acquired {
				rel.Release(rwMutexContextSemaValue)
			}
			return err
		}
		acquired = append(acquired, sema)
	}
	return nil
}

// Unlock releases the write lock acquired by Lock.
func (m *RWMutexContext) Unlock() {
	for sema := range m.value.all() {
		sema.Release(rwMutexContextSemaValue)
	}
	m.value.unlock()
}

func (m *RWMutexContext) get(ctx context.Context) (*semaphore.Weighted, error) {
	if sema := m.value.tryGet(); sema != nil {
		return sema, nil
	}
	return m.value.getSlow(ctx, func() *semaphore.Weighted {
		return semaphore.NewWeighted(rwMutexContextSemaValue)
	})
}

// RLock acquires and returns a reader lock on the mutex on success, otherwise
// `ctx.Err()` on failure.
//
// Note this is *not* safe for recursive read locking.
func (m *RWMutexContext) RLock(ctx context.Context) (RLock, error) {
	sema, err := m.get(ctx)
	if err != nil {
		return nil, err
	}
	if err := sema.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	return (*rwMutexContextRLock)(sema), nil
}

//------------------------------------------------------------------------------

func shuffleSlice[T any](values []T) {
	rand.Shuffle(len(values), func(i, j int) {
		values[i], values[j] = values[j], values[i]
	})
}
