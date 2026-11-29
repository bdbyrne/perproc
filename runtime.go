package perproc

import _ "unsafe"

//go:linkname runtime_procPin runtime.procPin
func runtime_procPin() int

//go:linkname runtime_procUnpin runtime.procUnpin
func runtime_procUnpin() int

// runtimeProcID returns the running processor ID.
func runtimeProcID() int {
	pid := runtime_procPin()
	runtime_procUnpin()
	return pid
}
