package perproc

import (
	"context"
	"iter"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"

	"golang.org/x/sync/semaphore"
)

// valueShardsLenMax is the maximum slice length to maintain for shards before
// deferring to the overflow map.
const valueShardsLenMax = 256

// valueBase represents the common base for a value that's sharded by running
// processor ID.
type valueBase struct {
	// shards are the per-CPU values.
	//
	// The concrete type is `*[]unsafe.Pointer`, where the slice or
	// individual shards may be `nil` if uninitialized. The size of the
	// slice will only grow, never shrink, up to a max size of
	// `valueShardsLenMax`.
	shards unsafe.Pointer

	// overflow are the per-CPU values for shards that exceed
	// `valueShardsLenMax`.
	//
	// The concrete type is `*sync.Map` and may be `nil` if uninitialized.
	overflow unsafe.Pointer
}

// tryGet returns the value for `shard` if it's initialized, otherwise `nil`.
func (v *valueBase) tryGet(shard int) unsafe.Pointer {
	if shard < valueShardsLenMax {
		shards := (*[]unsafe.Pointer)(atomicLoadPointerRelaxed(&v.shards))
		if shards == nil || shard >= len(*shards) {
			return nil
		}
		return atomicLoadPointerRelaxed(&(*shards)[shard])
	}

	overflow := (*sync.Map)(atomicLoadPointerRelaxed(&v.overflow))
	if overflow == nil {
		return nil
	} else if value, ok := overflow.Load(shard); ok {
		return value.(unsafe.Pointer)
	}
	return nil
}

// getSlowLocked gets the value for shard `shard`, initializing it if necessary
// by invoking `newValue`.
//
// It's required that concurrent calls to getSlowLocked are blocked via an
// external exclusive lock, i.e. it's not thread-safe. `newValue` will not be
// called if the shard's value is already initialized, otherwise it'll be called
// exactly once.
func (v *valueBase) getSlowLocked(shard int, newValue func() unsafe.Pointer) unsafe.Pointer {
	if value := v.tryGet(shard); value != nil {
		return value
	}

	value := newValue()

	if shard < valueShardsLenMax {
		shards := (*[]unsafe.Pointer)(v.shards)
		if shards != nil && shard < len(*shards) {
			atomic.StorePointer(&(*shards)[shard], value)
			return value
		}

		// Determine the new size of the shards slice and clone the
		// existing values.
		numShards := min(max(shard+1, runtime.GOMAXPROCS(0)), valueShardsLenMax)
		newShards := make([]unsafe.Pointer, numShards)
		if shards != nil {
			copy(newShards, *shards)
		}
		newShards[shard] = value
		atomic.StorePointer(&v.shards, unsafe.Pointer(&newShards))
		return value
	}

	if overflow := (*sync.Map)(v.overflow); overflow != nil {
		overflow.Store(shard, unsafe.Pointer(value))
		return value
	}

	overflow := &sync.Map{}
	overflow.Store(shard, value)
	atomic.StorePointer(&v.overflow, unsafe.Pointer(overflow))
	return value
}

// all iterates all initialized values.
//
// The returned values are not guaranteed to be stable between calls, i.e. new
// values may be created for shards concurrently unless it's guaranteed that
// calls to `getSlowLocked` are blocked. The shard values may be accessed
// concurrently.
func (v *valueBase) all() iter.Seq[unsafe.Pointer] {
	return func(yield func(unsafe.Pointer) bool) {
		if shards := (*[]unsafe.Pointer)(atomic.LoadPointer(&v.shards)); shards != nil {
			for shard := range len(*shards) {
				value := atomic.LoadPointer(&(*shards)[shard])
				if value != nil && !yield(value) {
					return
				}
			}
		}
		if overflow := (*sync.Map)(atomic.LoadPointer(&v.overflow)); overflow != nil {
			overflow.Range(func(_, value any) bool {
				return yield(value.(unsafe.Pointer))
			})
		}
	}
}

//------------------------------------------------------------------------------

// value represents a type value that's sharded by running processor ID.
type value[T any] struct {
	// mutex locks for `base`.
	mutex sync.Mutex

	// base handles the per-CPU values.
	base valueBase
}

// tryGet returns the value for the running processor if it's initialized,
// otherwise `nil`.
func (v *value[T]) tryGet() *T {
	return (*T)(v.base.tryGet(runtimeProcID()))
}

// getSlow gets the value for the running processor, initializing it if
// necessary by invoking `newValue`.
//
// `newValue` will not be called if the running processor's value is already
// initialized, otherwise it'll be called exactly once.
//
//go:noinline
func (v *value[T]) getSlow(newValue func() *T) *T {
	v.mutex.Lock()
	defer v.mutex.Unlock()

	return (*T)(v.base.getSlowLocked(runtimeProcID(), func() unsafe.Pointer {
		return unsafe.Pointer(newValue())
	}))
}

// all iterates all initialized values.
//
// The returned values are not guaranteed to be stable between calls unless the
// value is locked via `Lock`. The values may be accessed concurrently.
func (v *value[T]) all() iter.Seq[*T] {
	return func(yield func(*T) bool) {
		for v := range v.base.all() {
			if !yield((*T)(v)) {
				return
			}
		}
	}
}

// lock locks the value from per-CPU value initialization.
//
// When locked, calls to `Lock` or `getSlow` will block but `tryGet` will not,
// so the values may still be accessed concurrently.
func (v *value[T]) lock() {
	v.mutex.Lock()
}

// unlock unlock the value for per-CPU value initialization.
//
// It must be called exactly once for every `Lock`.
func (v *value[T]) unlock() {
	v.mutex.Unlock()
}

//------------------------------------------------------------------------------

// value represents a type value that's sharded by running processor ID that
// respects context timeouts and cancellations.
type valueContext[T any] struct {
	// sema locks for `base`.
	sema unsafe.Pointer

	// base handles the per-CPU values.
	base valueBase
}

// tryGet returns the value for the running processor if it's initialized,
// otherwise `nil`.
func (v *valueContext[T]) tryGet() *T {
	return (*T)(v.base.tryGet(runtimeProcID()))
}

func (v *valueContext[T]) getSema() *semaphore.Weighted {
	if sema := atomicLoadPointerRelaxed(&v.sema); sema != nil {
		return (*semaphore.Weighted)(sema)
	}
	sema := semaphore.NewWeighted(1)
	if atomic.CompareAndSwapPointer(&v.sema, nil, unsafe.Pointer(sema)) {
		return sema
	}
	return (*semaphore.Weighted)(atomic.LoadPointer(&v.sema))
}

// getSlow gets the value for the running processor, initializing it if
// necessary by invoking `newValue`.
//
// `newValue` will not be called if the running processor's value is already
// initialized, otherwise it'll be called exactly once.
//
//go:noinline
func (v *valueContext[T]) getSlow(ctx context.Context, newValue func() *T) (*T, error) {
	sema := v.getSema()
	if err := sema.Acquire(ctx, 1); err != nil {
		return nil, err
	}
	defer sema.Release(1)

	return (*T)(v.base.getSlowLocked(runtimeProcID(), func() unsafe.Pointer {
		return unsafe.Pointer(newValue())
	})), nil
}

// all iterates all initialized values.
//
// The returned values are not guaranteed to be stable between calls unless the
// value is locked via `Lock`. The values may be accessed concurrently.
func (v *valueContext[T]) all() iter.Seq[*T] {
	return func(yield func(*T) bool) {
		for v := range v.base.all() {
			if !yield((*T)(v)) {
				return
			}
		}
	}
}

// lock locks the value from per-CPU value initialization on success, otherwise
// `ctx.Err()` on failure.
//
// When locked, calls to `Lock` or `getSlow` will block but `tryGet` will not,
// so the values may still be accessed concurrently.
func (v *valueContext[T]) lock(ctx context.Context) error {
	return v.getSema().Acquire(ctx, 1)
}

// unlock unlock the value for per-CPU value initialization.
//
// It must be called exactly once for every `Lock`.
func (v *valueContext[T]) unlock() {
	v.getSema().Release(1)
}
