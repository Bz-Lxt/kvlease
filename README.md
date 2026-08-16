# kvlease

进程内按 key 发放租约。到期视为释放，持有人可续期或主动释放。

```go
tab, err := kvlease.New(time.Minute)
_ = tab.Acquire("lock", "alice")
owner, ok := tab.Owner("lock")
```

演示命令：

```bash
go run ./cmd/kvlease resource alice
```
