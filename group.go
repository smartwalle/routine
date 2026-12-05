package routine

import (
	"context"
	"fmt"
	"sync"
)

// Group 用于管理一组并发任务：记录首个错误，并按需取消组内共享的上下文。
//
// 使用约束：
//
//  1. Go / Run 必须在 Wait 之前全部调用完，不允许与 Wait 并发。
//  2. 不允许在同一个 Group 内混用 Go 和 Run。
type Group struct {
	ctx    context.Context
	cancel context.CancelCauseFunc

	pool *Pool

	// wg 统计已提交、尚未结束的任务。
	wg sync.WaitGroup

	errOnce sync.Once
	err     error
}

// Group 创建一个任务组，并返回组内共享的上下文。
// 该上下文在 Wait 返回时被取消。
func (p *Pool) Group(ctx context.Context) (*Group, context.Context) {
	ctx, cancel := context.WithCancelCause(ctx)
	return &Group{
		ctx:    ctx,
		cancel: cancel,
		pool:   p,
	}, ctx
}

// Context 返回组内共享的上下文。
func (g *Group) Context() context.Context {
	return g.ctx
}

// Wait 等待组内所有任务结束，并返回首个被记录的错误。
// Wait 返回时，组内上下文被取消。
//
// 提交时组内上下文已取消的任务不会执行，取消原因会作为错误返回。
// 因此 Wait 返回 nil 表示所有任务都正常返回。
func (g *Group) Wait() error {
	g.wg.Wait()
	if g.cancel != nil {
		g.cancel(g.err)
	}
	return g.err
}

// Go 提交一个任务到组内执行。任务返回错误时取消组内上下文，
// 组内其余任务通过 ctx 感知到取消。
//
// 组内上下文已取消时该任务不会执行，取消原因由 Wait 返回。
// 取消只是信号：已排队的任务仍会被启动，不会被撤销；
// 任务是否提前结束，取决于它是否响应 ctx。
//
// 任务 panic 会被记为错误并取消组内上下文，同时仍交由池的 panic 处理器处理。
//
// 池子队列已满时本调用阻塞，直到队列腾出空间或池被关闭。
//
// 必须在 Wait 之前调用，不允许与 Wait 并发。
func (g *Group) Go(fn func(context.Context) error) {
	g.submit(fn, true)
}

// Run 提交一个任务到组内执行。
//
// Run 的任务返回错误时不取消组内上下文，组内其他任务不会因此中断；
// 只记录第一个错误并由 Wait 返回，其余任务的错误被丢弃。
//
// 组内上下文已取消时该任务不会执行，取消原因由 Wait 返回。
//
// 任务 panic 会被记为错误并取消组内上下文，同时仍交由池的 panic 处理器处理。
//
// 池子队列已满时本调用阻塞，直到队列腾出空间或池被关闭。
//
// 必须在 Wait 之前调用，不允许与 Wait 并发。
func (g *Group) Run(fn func(context.Context) error) {
	g.submit(fn, false)
}

func (g *Group) submit(fn func(context.Context) error, cancelOnError bool) {
	if fn == nil {
		return
	}

	select {
	case <-g.ctx.Done():
		// 组内上下文已取消，任务不再执行；记录取消原因，由 Wait 返回。
		g.setError(context.Cause(g.ctx), cancelOnError)
		return
	default:
	}

	g.wg.Add(1)
	var task = func() {
		defer g.wg.Done()
		defer func() {
			// 任务 panic 不算正常返回，记为错误后再交回池的 panic 处理器。
			if x := recover(); x != nil {
				if err, ok := x.(error); ok {
					g.setError(fmt.Errorf("task panic: %w", err), cancelOnError)
				} else {
					g.setError(fmt.Errorf("task panic: %v", x), cancelOnError)
				}
				panic(x)
			}
		}()

		if err := fn(g.ctx); err != nil {
			g.setError(err, cancelOnError)
		}
	}

	var err = g.pool.Go(task)
	if err == nil {
		return
	}
	g.setError(err, cancelOnError)
	g.wg.Done()
}

func (g *Group) setError(err error, cancel bool) {
	g.errOnce.Do(func() {
		g.err = err
		if cancel && g.cancel != nil {
			g.cancel(err)
		}
	})
}
