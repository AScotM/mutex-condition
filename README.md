# Mutex Condition 2.0

A standard-library Go concurrency laboratory with a bounded FIFO using sync.Mutex and two sync.Cond variables. Producers block on capacity or reject tasks; consumers wait for work. Closing wakes both groups and drains accepted tasks. SIGINT/SIGTERM stop admission and drain the queue.

## Build and test

```sh
go build -o mutex-condition main.go
go test -race -v main.go main_test.go
./mutex-condition -workers 16 -tasks 20000 -capacity 128
./mutex-condition -reject -json report.json -csv report.csv -plain
```

Use `-h` for options. Delay simulates service time. Logs are bounded. Metrics are internally consistent under one mutex; queue and runtime samples are independently collected. Latency includes admission wait and service; percentiles are logarithmic bucket upper bounds, not exact quantiles. Rate is cumulative. Queue wait time is aggregate producer blocking time, not mutex acquisition time. Worker random streams are seeded but scheduling is nondeterministic. JSON durations are nanoseconds. Failed tasks contribute no sent bytes. No external dependencies. Go 1.23 or newer recommended.

License: GPL-3.0-only.
