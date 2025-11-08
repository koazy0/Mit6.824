package main

import (
	"testing"

	"Mit6.824/lecture1/common"
)

// RunMapReduce MapReduce极简框架
func BenchmarkRunMapReduce(b *testing.B) {
	for i := 0; i < b.N; i++ {
		RunMapReduce(common.ReadFileFromDir("./docs"))
	}
}
