package perproc

import (
	"fmt"
	"runtime"
	"slices"
	"testing"
	"unsafe"
)

func testGOMAXPROCS(t *testing.T, value int) {
	save := runtime.GOMAXPROCS(value)
	t.Cleanup(func() { runtime.GOMAXPROCS(save) })
}

func TestValueBase(t *testing.T) {
	const maxProcs = 4
	testGOMAXPROCS(t, maxProcs)

	for shard := 1; shard <= 2*valueShardsLenMax; shard *= 2 {
		t.Run(fmt.Sprintf("shard-%d", shard), func(t *testing.T) {
			var base valueBase

			if value := base.tryGet(shard); value != nil {
				t.Fatal("unexpected non-nil value")
			}

			if got := slices.Collect(base.all()); len(got) != 0 {
				t.Fatal("unexpected all values")
			}

			want := unsafe.Pointer(new(int))
			called := false
			newValue := func() unsafe.Pointer {
				if called {
					t.Fatal("already called")
				}
				called = true
				return want
			}

			if got := base.getSlowLocked(1, newValue); got != want {
				t.Fatal("unexpected value")
			} else if !called {
				t.Fatal("unexpected not called")
			}

			if got := base.tryGet(1); got != want {
				t.Fatal("unexpected new value")
			}

			if got := base.getSlowLocked(1, newValue); got != want {
				t.Fatal("unexpected new value")
			}

			if got := base.tryGet(0); got != nil {
				t.Fatal("unexpected initialized value")
			}

			if got := slices.Collect(base.all()); len(got) != 1 || got[0] != want {
				t.Fatal("unexpected all values")
			}
		})
	}

	t.Run("grow", func(t *testing.T) {
		values := make([]unsafe.Pointer, 2*valueShardsLenMax)
		for shard := range values {
			values[shard] = unsafe.Pointer(new(int))
		}

		var base valueBase
		called := 0
		for shard := range 2 * valueShardsLenMax {
			newValue := func() unsafe.Pointer {
				called++
				return values[shard]
			}

			if value := base.tryGet(shard); value != nil {
				t.Fatal("unexpected non-nil value")
			}

			if got := base.getSlowLocked(shard, newValue); got != values[shard] {
				t.Fatal("unexpected new value")
			} else if called != shard+1 {
				t.Fatal("unexpected called")
			}

			set := make(map[unsafe.Pointer]struct{})
			for idx := range shard + 1 {
				set[values[idx]] = struct{}{}
			}
			for value := range base.all() {
				if _, ok := set[value]; !ok {
					t.Fatal("unexpected iterated value")
				}
				delete(set, value)
			}
			if len(set) != 0 {
				t.Fatal("unexpected missing value")
			}
		}
	})
}
