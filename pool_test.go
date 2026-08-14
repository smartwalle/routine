package routine

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPool_OnPanicContinuesWorker(t *testing.T) {
	p := New(WithMaxWorkers(1), WithCapacity(1))
	t.Cleanup(p.Close)

	handled := make(chan struct{})
	p.OnPanic(func(any) {
		close(handled)
	})
	if err := p.Go(func() { panic("test panic") }); err != nil {
		t.Fatal(err)
	}

	select {
	case <-handled:
	case <-time.After(time.Second):
		t.Fatal("panic handler was not called")
	}

	completed := make(chan struct{})
	if err := p.Go(func() { close(completed) }); err != nil {
		t.Fatal(err)
	}
	select {
	case <-completed:
	case <-time.After(time.Second):
		t.Fatal("worker did not continue after panic")
	}
}

func TestFinishWorker_ReplacesWorkerForSingleSubmitter(t *testing.T) {
	p := New(WithMaxWorkers(1), WithCapacity(0), WithIdleTimeout(time.Hour))
	t.Cleanup(p.Close)

	// 模拟 worker 已收到回收标记，而唯一提交者正在等待直接交接任务。
	p.workerCount.Store(1)
	p.workerWG.Add(1)
	p.submitState.Store(1)
	defer p.endSubmit()
	p.finishWorker()

	completed := make(chan struct{})
	select {
	case p.taskQueue <- func() { close(completed) }:
	case <-time.After(time.Second):
		t.Fatal("replacement worker was not started")
	}
	select {
	case <-completed:
	case <-time.After(time.Second):
		t.Fatal("replacement worker did not execute task")
	}
}

func TestPool_ConcurrentSubmitAndClose(t *testing.T) {
	for _, queueCapacity := range []int32{0, 1, 10, 100} {
		for _, trySubmit := range []bool{false, true} {
			name := "Go"
			if trySubmit {
				name = "TryGo"
			}
			t.Run(name+"/queue="+strconv.Itoa(int(queueCapacity)), func(t *testing.T) {
				testPoolConcurrentSubmitAndClose(t, 4, queueCapacity, 32, trySubmit)
			})
		}
	}
}

func testPoolConcurrentSubmitAndClose(t *testing.T, maxWorkers, queueCapacity int32, taskCount int, trySubmit bool) {
	t.Helper()

	p := New(
		WithMaxWorkers(maxWorkers),
		WithCapacity(queueCapacity),
		WithIdleTimeout(time.Hour),
	)

	started := make(chan struct{}, maxWorkers)
	release := make(chan struct{})
	for i := int32(0); i < maxWorkers; i++ {
		if err := p.Go(func() {
			started <- struct{}{}
			<-release
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i := int32(0); i < maxWorkers; i++ {
		<-started
	}

	start := make(chan struct{})
	errs := make(chan error, taskCount)
	var completed atomic.Int32
	var submitters sync.WaitGroup
	submitters.Add(taskCount)
	for i := 0; i < taskCount; i++ {
		go func() {
			defer submitters.Done()
			<-start

			fn := func() { completed.Add(1) }
			if trySubmit {
				errs <- p.TryGo(fn)
				return
			}
			errs <- p.Go(fn)
		}()
	}

	close(start)
	go func() {
		<-p.closed
		close(release)
	}()
	closeDone := make(chan struct{})
	go func() {
		p.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return")
	}
	submitters.Wait()
	close(errs)

	var accepted int32
	for err := range errs {
		switch err {
		case nil:
			accepted++
		case ErrPoolClosed:
		case ErrPoolOverloaded:
			if !trySubmit {
				t.Fatalf("Go returned %v", err)
			}
		default:
			t.Fatalf("submit error = %v", err)
		}
	}
	if got := completed.Load(); got != accepted {
		t.Fatalf("completed %d tasks, want %d accepted tasks", got, accepted)
	}
}

func FuzzPool(f *testing.F) {
	for _, seed := range [][4]byte{{0, 0, 0, 0}, {1, 1, 7, 1}, {7, 15, 63, 1}} {
		f.Add(seed[0], seed[1], seed[2], seed[3])
	}

	f.Fuzz(func(t *testing.T, rawWorkers, rawCapacity, rawTaskCount, rawPanic byte) {
		maxWorkers := int32(rawWorkers%8) + 1
		queueCapacity := int(rawCapacity % 16)
		taskCount := int(rawTaskCount % 64)
		panicEveryOtherTask := rawPanic&1 != 0
		p := New(
			WithMaxWorkers(maxWorkers),
			WithCapacity(int32(queueCapacity)),
		)

		var completed atomic.Int32
		var handled atomic.Int32
		p.OnPanic(func(any) {
			handled.Add(1)
		})

		var wantCompleted int32
		var wantHandled int32
		for i := 0; i < taskCount; i++ {
			if panicEveryOtherTask && i%2 == 0 {
				wantHandled++
				if err := p.Go(func() { panic("test panic") }); err != nil {
					t.Fatal(err)
				}
				continue
			}

			wantCompleted++
			if err := p.Go(func() { completed.Add(1) }); err != nil {
				t.Fatal(err)
			}
		}
		p.Close()

		if got := completed.Load(); got != wantCompleted {
			t.Fatalf("completed %d tasks, want %d", got, wantCompleted)
		}
		if got := handled.Load(); got != wantHandled {
			t.Fatalf("handled %d panics, want %d", got, wantHandled)
		}
	})
}

func TestPool_IdleTimeoutNegativeDisablesReaping(t *testing.T) {
	p := New(WithMaxWorkers(2), WithCapacity(0), WithIdleTimeout(-1))

	// 启动两个 worker，任务结束后它们进入空闲状态。
	started := make(chan struct{}, 2)
	for i := 0; i < 2; i++ {
		if err := p.Go(func() {
			started <- struct{}{}
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		<-started
	}

	// 空闲后等待足够长时间，worker 不应被回收。
	time.Sleep(100 * time.Millisecond)
	if got := p.workerCount.Load(); got != 2 {
		t.Fatalf("workerCount = %d, want 2 (idle workers should not be reaped)", got)
	}

	// Close 必须正常返回，不能因未启动清理而阻塞。
	closeDone := make(chan struct{})
	go func() {
		p.Close()
		close(closeDone)
	}()
	select {
	case <-closeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return")
	}
}

func FuzzPool_ConcurrentSubmitAndClose(f *testing.F) {
	for _, seed := range [][4]byte{{1, 0, 1, 0}, {4, 1, 32, 0}, {8, 15, 63, 1}} {
		f.Add(seed[0], seed[1], seed[2], seed[3])
	}

	f.Fuzz(func(t *testing.T, rawWorkers, rawCapacity, rawTaskCount, rawTrySubmit byte) {
		maxWorkers := int32(rawWorkers%8) + 1
		queueCapacity := int32(rawCapacity % 16)
		taskCount := int(rawTaskCount%64) + 1
		trySubmit := rawTrySubmit&1 != 0

		testPoolConcurrentSubmitAndClose(t, maxWorkers, queueCapacity, taskCount, trySubmit)
	})
}
