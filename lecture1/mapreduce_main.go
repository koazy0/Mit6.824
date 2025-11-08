package main

import (
	"strings"
	"sync"
	"unicode"
)

type KV struct {
	Key   string
	Value int
}

// Map 用户Map函数 梳理分词
func Map(doc string, content string, ch chan KV) {
	f := func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }
	words := strings.FieldsFunc(content, f)

	for _, w := range words {
		w = strings.ToLower(w)
		ch <- KV{w, 1}
	}
}

// Reduce 用户Reduce函数 统计出现次数
func Reduce(ch chan KV) map[string]int {
	result := make(map[string]int)
	for kv := range ch { //一直读取数据直到通道关闭
		result[kv.Key] += kv.Value
	}
	return result
}

// RunMapReduce MapReduce的极简框架
func RunMapReduce(input map[string]string) {
	var (
		wg        = sync.WaitGroup{}
		mapWorker = len(input)         //有多少篇文章，就建立多少个mapWorker
		chKV      = make(chan KV, 100) //给通道建立100的缓冲区
	)
	wg.Add(mapWorker)

	for title, docs := range input {
		go func(title, docs string) {
			Map(title, docs, chKV)
			wg.Done()
		}(title, docs)
	}
	//新起一个协程关闭channel
	go func() {
		wg.Wait()
		close(chKV)
	}()

	//初始化Reduce协程
	var (
		reduceWorker = 26                         //有26个字母
		result       = make([]map[string]int, 26) //存一个数组，26个reduce的结果分别存储在对应位置
		chReduce     = make([]chan KV, 26)        //通道，用于给reduce分配任务
		wgReduce     = sync.WaitGroup{}
	)
	wgReduce.Add(reduceWorker)
	for i := 0; i < reduceWorker; i++ {
		chReduce[i] = make(chan KV, 100) //主协程里面先把channel初始化
		go func(index int) {
			result[index] = Reduce(chReduce[index])
			wgReduce.Done()
		}(i)
	}

	//将每个Map协程处理好的kv分配到Reduce协程中
	for kv := range chKV {
		index := kv.Key[0] - 'a' //如果首字母为a，那么数组下标为0，以此类推
		chReduce[index] <- kv    //分配给对应的reduce任务
	}

	//能走到这，说明Map协程全部工作完毕，即对于reduce任务来说没有输入
	//因此需要关闭reduce的输入
	for i := 0; i < reduceWorker; i++ {
		close(chReduce[i])
	}
	wgReduce.Wait() //等待每个reduce任务处理完
	//后续无关紧要的输出处理
	//...
}
