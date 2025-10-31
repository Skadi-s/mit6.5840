实验 1：MapReduce

**6.5840 - 2025年春季**

**介绍**

在本实验中，您将构建一个 MapReduce 系统。您将实现一个工作器进程，该进程调用应用程序的 Map 和 Reduce 函数并处理文件的读取和写入；同时实现一个协调器进程，负责向工作器分配任务并处理工作器故障的情况。您将构建一个与 MapReduce 论文中描述的系统类似的东西。

（注意：本实验使用"coordinator"代替论文中的"master"。）

**开始实验**

```
$ git clone git://g.csail.mit.edu/6.5840-golabs-2025 6.5840
$ cd 6.5840
$ ls
Makefile src
```

我们在 `src/main/mrsequential.go`中为您提供了一个简单的顺序 MapReduce 实现。它在一个单独的进程中，一次运行一个 map 和 reduce 任务。我们还为您提供了几个 MapReduce 应用程序：`mrapps/wc.go`中的单词计数，以及 `mrapps/indexer.go`中的文本索引器。您可以按如下方式顺序运行单词计数：

```
$ cd ~/6.5840
$ cd src/main
$ go build -buildmode=plugin ../mrapps/wc.go
$ rm mr-out*
$ go run mrsequential.go wc.so pg*.txt
$ more mr-out-0
A 509
ABOUT 2
ACT 8
...
```

`mrsequential.go`将其输出留在文件 `mr-out-0`中。输入来自名为 `pg-xxx.txt`的文本文件。请随意从 `mrsequential.go`中借用代码。您还应该查看 `mrapps/wc.go`以了解 MapReduce 应用程序代码的样子。

对于本实验及所有其他实验，我们可能会对我们提供的代码进行更新。为确保您可以获取这些更新并使用 `git pull`轻松合并它们，最好将我们提供的代码保留在原始文件中。您可以按照实验说明中的指示添加代码；只是不要移动它。将自己的新函数放在新文件中是可以的。

**您的任务**

您的任务是实现一个分布式的 MapReduce，包括两个程序：协调器（coordinator）和工作器（worker）。将只有一个协调器进程，以及一个或多个并行执行的工作器进程。在实际系统中，工作器会运行在许多不同的机器上，但在本实验中，您将在一台机器上运行它们。工作器将通过 RPC 与协调器通信。每个工作器进程将循环地向协调器请求任务，从一个或多个文件读取任务的输入，执行任务，将任务的输出写入一个或多个文件，然后再次向协调器请求新任务。协调器应能检测到工作器是否在合理的时间内（对于本实验，使用十秒）未完成其任务，并将相同的任务分配给不同的工作器。

我们为您提供了一些起始代码。协调器和工作器的"main"例程分别在 `main/mrcoordinator.go`和 `main/mrworker.go`中；请不要更改这些文件。您应该将您的实现放在 `mr/coordinator.go`、`mr/worker.go`和 `mr/rpc.go`中。

以下是如何在单词计数 MapReduce 应用程序上运行您的代码的方法。首先，确保单词计数插件是新构建的：

```
$ go build -buildmode=plugin ../mrapps/wc.go
```

在 `main`目录中，运行协调器。

```
$ rm mr-out*
$ go run mrcoordinator.go pg-*.txt
```

`mrcoordinator.go`的 `pg-*.txt`参数是输入文件；每个文件对应一个"分片"（split），是一个 Map 任务的输入。

在一个或多个其他窗口中，运行一些工作器：

```
$ go run mrworker.go wc.so
```

当工作器和协调器完成后，查看 `mr-out-*`中的输出。当您完成实验时，输出文件的排序并集应与顺序输出匹配，如下所示：

```
$ cat mr-out-* | sort | more
A 509
ABOUT 2
ACT 8
...
```

我们在 `main/test-mr.sh`中为您提供了一个测试脚本。测试检查当给定 `pg-xxx.txt`文件作为输入时，wc 和 indexer 这两个 MapReduce 应用程序是否产生正确的输出。测试还检查您的实现是否并行运行 Map 和 Reduce 任务，以及您的实现是否能从运行任务时崩溃的工作器中恢复。

如果您现在运行测试脚本，它会挂起，因为协调器永远不会完成：

```
$ cd ~/6.5840/src/main
$ bash test-mr.sh
*** Starting wc test.
```

您可以在 `mr/coordinator.go`的 `Done`函数中将 `ret := false`改为 `true`，这样协调器会立即退出。然后：

```
$ bash test-mr.sh
*** Starting wc test.
sort: No such file or directory
cmp: EOF on mr-wc-all
--- wc output is not the same as mr-correct-wc.txt
--- wc test: FAIL
$
```

测试脚本期望在名为 `mr-out-X`的文件中看到输出，每个 reduce 任务对应一个文件。`mr/coordinator.go`和 `mr/worker.go`的空实现不会产生这些文件（或做任何其他事情），所以测试失败。

当您完成时，测试脚本的输出应该如下所示：

```
$ bash test-mr.sh
*** Starting wc test.
--- wc test: PASS
*** Starting indexer test.
--- indexer test: PASS
*** Starting map parallelism test.
--- map parallelism test: PASS
*** Starting reduce parallelism test.
--- reduce parallelism test: PASS
*** Starting job count test.
--- job count test: PASS
*** Starting early exit test.
--- early exit test: PASS
*** Starting crash test.
--- crash test: PASS
*** PASSED ALL TESTS
$
```

您可能会看到一些来自 Go RPC 包的错误，看起来像：

```
2019/12/16 13:27:09 rpc.Register: method "Done" has 1 input parameters; needs exactly three
```

忽略这些消息；将协调器注册为 RPC 服务器时会检查其所有方法是否适合 RPC（具有 3 个输入参数）；我们知道 `Done`不是通过 RPC 调用的。

此外，根据您终止工作器进程的策略，您可能会看到一些如下形式的错误：

```
2025/02/11 16:21:32 dialing:dial unix /var/tmp/5840-mr-501: connect: connection refused
```

每个测试中出现少量此类消息是正常的；它们发生在协调器退出后，工作器无法联系到协调器 RPC 服务器时。

**一些规则**

- map 阶段应将中间键划分为 `nReduce`个桶，对应 `nReduce`个 reduce 任务，其中 `nReduce`是 reduce 任务的数量——即 `main/mrcoordinator.go`传递给 `MakeCoordinator()`的参数。
- 每个 mapper 应创建 `nReduce`个中间文件，供 reduce 任务使用。
- 工作器实现应将第 X 个 reduce 任务的输出放入文件 `mr-out-X`中。
- 一个 `mr-out-X`文件应包含 Reduce 函数输出的每一行。该行应使用 Go 的 `"%v %v"`格式生成，调用时传入键和值。请查看 `main/mrsequential.go`中注释为"this is the correct format"的行。如果您的实现偏离此格式太多，测试脚本将失败。
- 您可以修改 `mr/worker.go`、`mr/coordinator.go`和 `mr/rpc.go`。您可以临时修改其他文件进行测试，但请确保您的代码能在原始版本下工作；我们将使用原始版本进行测试。
- 工作器应将中间的 Map 输出放在当前目录的文件中，以便您的工作器稍后可以将它们作为 Reduce 任务的输入读取。
- `main/mrcoordinator.go`期望 `mr/coordinator.go`实现一个 `Done()`方法，当 MapReduce 作业完全完成时返回 true；此时，`mrcoordinator.go`将退出。
- 当作业完全完成后，工作器进程应该退出。实现这一点的一个简单方法是使用 `call()`的返回值：如果工作器无法联系到协调器，它可以假定协调器因为作业完成而已退出，因此工作器也可以终止。根据您的设计，您可能还会发现有一个"请退出"的伪任务由协调器分配给工作器会很有帮助。

**提示**

- 开始的一种方法是修改 `mr/worker.go`中的 `Worker()`函数，使其向协调器发送 RPC 请求任务。然后修改协调器，用尚未开始的 map 任务的文件名进行响应。然后修改工作器读取该文件并调用应用程序的 Map 函数，如 `mrsequential.go`中所示。
- 应用程序的 Map 和 Reduce 函数是在运行时使用 Go 的 plugin 包加载的，从以 `.so`结尾的文件中加载。
- 如果您更改了 `mr/`目录中的任何内容，您可能需要重新构建您使用的任何 MapReduce 插件，使用类似 `go build -buildmode=plugin ../mrapps/wc.go`的命令。
- 本实验依赖于工作器共享一个文件系统。当所有工作器在同一台机器上运行时，这很简单，但如果工作器在不同的机器上运行，则需要像 GFS 这样的全局文件系统。
- 中间文件的一个合理命名约定是 `mr-X-Y`，其中 X 是 Map 任务编号，Y 是 reduce 任务编号。
- 工作器的 map 任务代码需要一种方法将中间键/值对存储到文件中，以便在 reduce 任务期间可以正确读回。一种可能性是使用 Go 的 `encoding/json`包。要以 JSON 格式将键/值对写入打开的文件：`enc := json.NewEncoder(file) for _, kv := ... {    err := enc.Encode(&kv) }`并将这样的文件读回：`dec := json.NewDecoder(file) for {    var kv KeyValue    if err := dec.Decode(&kv); err != nil {        break    }    kva = append(kva, kv) }`
- 您的工作器的 map 部分可以使用 `ihash(key)`函数（在 `worker.go`中）为给定键选择 reduce 任务。
- 您可以从 `mrsequential.go`中窃取一些代码，用于读取 Map 输入文件、在 Map 和 Reduce 之间对中间键/值对进行排序以及将 Reduce 输出存储在文件中。
- 协调器作为 RPC 服务器，将是并发的；不要忘记锁定共享数据。
- 使用 Go 的竞争检测器，使用 `go run -race`。`test-mr.sh`开头有注释说明如何使用 `-race`运行它。当我们给您的实验评分时，我们不会使用竞争检测器。然而，如果您的代码存在竞争，即使没有竞争检测器，我们在测试时它也很可能会失败。
- 工作器有时需要等待，例如，reduce 任务必须等到最后一个 map 任务完成后才能开始。一种可能性是工作器定期向协调器请求工作，在每次请求之间使用 `time.Sleep()`睡眠。另一种可能性是协调器中的相关 RPC 处理程序使用循环进行等待，可以使用 `time.Sleep()`或 `sync.Cond`。Go 为每个 RPC 在自己的线程中运行处理程序，因此一个处理程序正在等待的事实不会阻止协调器处理其他 RPC。
- 协调器无法可靠地区分崩溃的工作器、活着但因某种原因停滞的工作器以及正在执行但速度太慢而无用的工作器。您能做的最好是让协调器等待一段时间，然后放弃并将任务重新分配给不同的工作器。对于本实验，让协调器等待十秒；之后协调器应假定工作器已死亡（当然，它可能没有死）。
- 如果您选择实现备份任务（论文第 3.6 节），请注意我们测试您的代码在工作器执行任务而不崩溃时不会调度多余的任务。备份任务只应在相对较长的时间段（例如 10 秒）后才被调度。
- 为了测试崩溃恢复，您可以使用 `mrapps/crash.go`应用程序插件。它会在 Map 和 Reduce 函数中随机退出。
- 为确保在发生崩溃时没有人观察到部分写入的文件，MapReduce 论文提到了使用临时文件并在完全写入后原子化重命名的技巧。您可以使用 `ioutil.TempFile`（如果您运行的是 Go 1.17 或更高版本，则使用 `os.CreateTemp`）来创建临时文件，并使用 `os.Rename`来原子化地重命名它。
- `test-mr.sh`在子目录 `mr-tmp`中运行其所有进程，因此如果出现问题并且您想查看中间文件或输出文件，请查看那里。
- 可以随意临时修改 `test-mr.sh`使其在失败的测试后退出，这样脚本就不会继续测试（并覆盖输出文件）。
- `test-mr-many.sh`连续多次运行 `test-mr.sh`，您可能想这样做以发现低概率错误。它接受一个参数作为运行测试的次数。您不应并行运行多个 `test-mr.sh`实例，因为协调器将重用相同的套接字，导致冲突。
- Go RPC 仅发送名称以大写字母开头的结构体字段。子结构也必须具有大写的字段名称。
- 当调用 RPC 的 `call()`函数时，回复结构体应包含所有默认值。RPC 调用应如下所示：`reply := SomeType{} call(..., &reply)`在调用之前不要设置 `reply`的任何字段。如果您传递具有非默认字段的回复结构体，RPC 系统可能会静默地返回不正确的值。

**无学分的挑战练习**

- 实现您自己的 MapReduce 应用程序（参见 `mrapps/*`中的示例），例如，DistributedGrep（MapReduce 论文第 2.3 节）。
- 让您的 MapReduce 协调器和工作器在不同的机器上运行，就像在实际环境中那样。您需要设置 RPC 通过 TCP/IP 进行通信（参见 `Coordinator.server()`中注释掉的行），并使用共享文件系统读写文件。例如，您可以 ssh 到 MIT 的多台 Athena 集群机器，这些机器使用 AFS 共享文件；或者您可以租用几台 AWS 实例并使用 S3 进行存储。