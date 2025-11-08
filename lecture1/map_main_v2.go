package main

import (
	"runtime"
	"sort"
	"strings"
	"sync"
	"unicode"
)

func Default2(input map[string]string) {
	//Map阶段
	//now := time.Now()

	result := map[string]int{}
	keysmap := map[string]struct{}{}
	workers := runtime.NumCPU()                 // 固定并发度
	taskCh := make(chan string, workers)        // 任务队列
	resCh := make(chan map[string]int, workers) // 结果队列
	keys := make([]string, 0, 50)
	wg := sync.WaitGroup{}

	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			local := map[string]int{}
			f := func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }
			for content := range taskCh {
				for _, w := range strings.FieldsFunc(content, f) {
					local[strings.ToLower(w)]++
				}
			}
			resCh <- local
		}()
	}

	// 发送任务
	go func() {
		for _, content := range input {
			taskCh <- content
		}
		close(taskCh) // 通知worker没有新任务
	}()

	// 等待所有worker结束，关闭通道
	go func() {
		wg.Wait()
		close(resCh)
	}()

	for res := range resCh {
		for w, c := range res {
			keysmap[w] = struct{}{}
			result[w] += c
		}
	}

	for key, _ := range keysmap {
		keys = append(keys, key)
	}
	sort.Strings(keys)
}
