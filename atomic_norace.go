//go:build !race

package perproc

import "unsafe"

func atomicLoadPointerRelaxed(ptr *unsafe.Pointer) unsafe.Pointer {
	return *ptr
}
