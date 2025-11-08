package main

import (
	"testing"

	"Mit6.824/lecture1/common"
)

func BenchmarkDefault1(b *testing.B) {
	for i := 0; i < b.N; i++ {
		Default1(common.ReadFileFromDir("./docs"))
	}
}
