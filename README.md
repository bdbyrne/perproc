# perproc

WIP, Unstable Draft

```
goos: linux
goarch: amd64
pkg: github.com/bdbyrne/perproc
cpu: Intel(R) Core(TM) i9-14900F
BenchmarkPerprocRWMutexRLock
BenchmarkPerprocRWMutexRLock              	121224036	         9.904 ns/op
BenchmarkPerprocRWMutexRLock-2            	241565949	         4.965 ns/op
BenchmarkPerprocRWMutexRLock-8            	788932719	         1.431 ns/op
BenchmarkPerprocRWMutexRLock-32           	1000000000	         0.5201 ns/op
BenchmarkPerprocPaddedRWMutexRLock
BenchmarkPerprocPaddedRWMutexRLock        	100000000	        10.02 ns/op
BenchmarkPerprocPaddedRWMutexRLock-2      	240221533	         4.962 ns/op
BenchmarkPerprocPaddedRWMutexRLock-8      	857531220	         1.316 ns/op
BenchmarkPerprocPaddedRWMutexRLock-32     	1000000000	         0.4842 ns/op
BenchmarkPerprocRWMutexContextRLock
BenchmarkPerprocRWMutexContextRLock       	51373101	        22.00 ns/op
BenchmarkPerprocRWMutexContextRLock-2     	100000000	        11.07 ns/op
BenchmarkPerprocRWMutexContextRLock-8     	333760078	         3.018 ns/op
BenchmarkPerprocRWMutexContextRLock-32    	743121624	         1.489 ns/op
BenchmarkSyncRWMutexRLock
BenchmarkSyncRWMutexRLock                	143957962	         8.337 ns/op
BenchmarkSyncRWMutexRLock-2              	99628774	        12.73 ns/op
BenchmarkSyncRWMutexRLock-8              	86174252	        13.83 ns/op
BenchmarkSyncRWMutexRLock-32             	57957835	        20.45 ns/op
```
