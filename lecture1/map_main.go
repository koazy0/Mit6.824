package main

import (
	"sort"
	"strings"
	"sync"
	"unicode"

	"Mit6.824/lecture1/common"
)

func Default1(input map[string]string) {
	//Map阶段
	//now := time.Now()

	result := map[string]int{}
	keysmap := map[string]struct{}{}

	var (
		wg   sync.WaitGroup
		lock sync.Mutex
		keys []string
	)
	for _, content := range input {
		wg.Add(1)
		go func(content string) {
			f := func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }
			words := strings.FieldsFunc(content, f)
			for _, word := range words {
				wg.Add(1)
				go func(w string) {
					lock.Lock()
					//keys = append(keys, w)
					keysmap[w] = struct{}{}
					w = strings.ToLower(w)
					result[w] = result[w] + 1
					lock.Unlock()
					wg.Done()
				}(word)
			}
			wg.Done()
		}(content)
	}
	wg.Wait()
	for key, _ := range keysmap {
		keys = append(keys, key)
	}
	//seconds := time.Now().Sub(now).Seconds()

	sort.Strings(keys)
	//fmt.Println(seconds)
	//fmt.Println("Word\tCount")
	//for _, k := range keys {
	//	fmt.Printf("%s\t%d\n", k, result[k])
	//}
}

func main() {
	Default1(common.ReadFileFromDir("./docs"))
}
