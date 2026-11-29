//go:build race

package perproc

import (
	"sync/atomic"
	"unsafe"
)

func atomicLoadPointerRelaxed(ptr *unsafe.Pointer) unsafe.Pointer {
	return atomic.LoadPointer(ptr)
}
