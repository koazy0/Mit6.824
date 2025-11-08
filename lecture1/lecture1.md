# 6.824-1

> 导语：
6.824在牛客上一直是所谓的神课，非ban必学的这种；本科时也曾看过一点，但是越看越迷糊，甚至因为看不懂而焦虑。在云原生环境泛滥的今天，了解掌握分布式确实是很有必要的；而且现在，不管是自己的认知还是技能都上了一个新的台阶，回过头来重新钻研，确实也有不一样的理解和收获。在阅读感悟当中，我会尽量用go语言阐述其中所讲，权当个人感悟理解，仅供参考。


## 论文

### 引
lecture1中，讲到了一篇google的论文：`MapReduce: Simplified Data Processing on Large Clusters `，这是一篇04年的论文，主要讲了google当时自研了一个框架，或者说一种思路叫做 `MapReduce`，用于在多机器集群中并发执行任务。先从最简单的讲起吧。
对于每一个任务（或者最简单的函数）都有输入输出这两块，而整个任务就是对输入的处理逻辑和过程，最后输出。举个例子，加入我现在有一篇英文文档，现在我要统计每个单词出现的次数，那么我的输入就是一篇英文文档，我的输出类似如下结构`abandon 1,the 100`。那么最简单的方法是用一个`map[string]int`来统计每个单词出现的次数，代码如下所示。
```go
// Count 统计每个单词出现的次数
// @param 所有单词的数组
func Count(words []string) map[string]int {
	result := make(map[string]int, len(words))
	for _, word := range words {
		result[word]++
	}
	return result
}
```
如果输入不多，一个简单的程序就能运行了。然而当输入的数据是GB、TB乃至PB级别的时候，显然对内存的要求极大，而且单个程序处理的时间就长了。因此，很自然而然的想到，用多进程/线程/协程进行处理，然后将结果统一输出。每个协程处理一个数组，因此我们这里对输入的要求是二阶数组。
```go 
// CountV2 统计每个单词出现的次数
// @param 二阶数组，每个单词一个
func CountV2(wordsArray [][]string) map[string]int {
	result := make(map[string]int)
	wg := sync.WaitGroup{}
	worker := len(wordsArray) //让worker个协程来处理
	wg.Add(worker)
	for i := 0; i < worker; i++ {
		go func(index int) { //新建协程，并行处理
			for j := 0; j < len(wordsArray[i]); j++ {
				result[wordsArray[i][j]]++ //这里其实应该加锁的，但是先摒弃掉细节
			}
			wg.Done()
		}(i)
	}
	wg.Wait() //阻塞，等待所有的协程执行完
	return result
}
```
对于上面的函数来讲，他对输入做了分组，然后分组进行处理。假设这时候我又新增一个要求：我要按照出现的频次输出top100，或者对结果进行其他的处理，那对一个大数组来进行排序处理最后输出，我们会自然而然的想到也用多协程进行处理输出。因此可以引出一个观点：数据的输入需要分组处理，输出也需要分组处理，可以抽象成输入->中间态->输出这样一个逻辑（这里的分组也可以替换为多线程）。这两个阶段正好是这篇文章里面提到的 `Map`（映射） 和 `Reduce`（规约），分别做输入处理和输出处理，而对于中间的箭头这样一个分配任务的过程来说，我们（一般编程人员）不去关心这个分布式框架是如何实现的，框架又是是如何分配任务的，而只需要去解决`Map`和`Reduce`这两块的逻辑，就行了。
可能听起来仍旧有点抽象，我们再把问题升级一下。

### 手搓mapreduce

**问题升级**
现在我的要求是：统计多篇文章中，每个词语的频率，并且按照单词的首字母进行排序。在这里，`Map`就很好编写，主要逻辑就是生成一个键值对，比如`<"hello",1>`，如果hello多次出现就生成多个`<"hello",1>`，键值对，也可以统计完了再生成，但是生成多个键值对是有优势的，等会就能感受到。
```go
// KV 键值对结构体
type KV struct {
	Key   string
	Value int
}

// Map 用户Map函数 梳理分词
// @params doc 文章标题，这里我们用不到，只是和论文匹配一下格式
// @params cotent 文章的内容，先进行分词再进行统计
// @params ch 通道，用于将map后的结果传给框架进行处理
func Map(doc string, content string, ch chan KV) {

    // 进行分词处理，得到单词词组
	f := func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) }
	words := strings.FieldsFunc(content, f)
	
	for _, word := range words {
		word = strings.ToLower(word)
		ch <- KV{w, 1}
	}
}
```

当然，我们也要写一个`reduce`函数进行规约处理，对于每个传来的键值对进行统计处理

```go
// Reduce 用户Reduce函数 统计出现次数
// @params ch 传来的中间键值对
func Reduce(ch chan KV) map[string]int {
	result := make(map[string]int)
	for kv := range ch { //一直读取数据直到通道关闭
		result[kv.Key] += kv.Value
	}
	return result
}
```
`Map` 和`Reduce`两个函数写好了，现在我们需要写一个框架，去完成自动分片，或者说分配任务的一个功能。比如我们让每个Map函数，而这个框架是外部统一的入口，即输入是文章名和文章内容。于此同时，对每个`Map` 和`Reduce`的协程来说，框架需要做好任务的分配。不妨给每个`Map` 一个文章，每个`Reduce`只处理一个开头的字母，比如第0个协程就处理a开头的字母。具体如下所示

```go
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
```

### 性能测试
在这里，用了总共三个版本的代码进行测试：分别是mapReduce版本，默认版本，多协程版本。其余两个版本的代码示意如下。
* 默认版本：未将`map` `reduce`两个过程进行解耦，并且通过锁来进行对最终map的限制，进而导致耗时最初
* 多协程版本：并未对`map`进行并发限制，而是通过新起协程管道来处理统计；因为数据内容少（MB级别），时间消耗反而是最少的。
* 相关代码和测试都已上传至仓库，可以查看。

```shell
go test -bench=Default1 -benchtime=1x
```

除此以外，还有一些调优的经验，比如：
* 协程的数量太少并发度低，太高调度消耗会很大，一般设置为`runtime.NUMCPU()*2`个
* 同理channel也是，因为channel底层是一个循环队列，多个协程共用一个也会抢锁，我个人喜欢将缓冲区设置成作用在这个channel的协程数*2，或者直接`runtime.NUMCPU()*4`