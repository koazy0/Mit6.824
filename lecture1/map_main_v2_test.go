package main

import (
	"testing"

	"Mit6.824/lecture1/common"
)

func BenchmarkDefault2(b *testing.B) {
	for i := 0; i < b.N; i++ {
		Default2(common.ReadFileFromDir("./docs"))
	}
}
