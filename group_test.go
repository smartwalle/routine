package routine

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestGroup_WaitsOnlyForItsTasks(t *testing.T) {
	p := New(WithMaxWorkers(2), WithCapacity(1))
	t.Cleanup(p.Close)

	releasePoolTask := make(chan struct{})
	poolTaskStarted := make(chan struct{})
	if err := p.Go(func() {
		close(poolTaskStarted)
		<-releasePoolTask
	}); err != nil {
		t.Fatal(err)
	}
	<-poolTaskStarted

	g, _ := p.Group(context.Background())
	groupTaskDone := make(chan struct{})
	g.Go(func(context.Context) error {
		close(groupTaskDone)
		return nil
	})

	waitDone := make(chan error, 1)
	go func() {
		waitDone <- g.Wait()
	}()

	select {
	case err := <-waitDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Group.Wait did not return after its task completed")
	}
	<-groupTaskDone

	close(releasePoolTask)
}

func TestGroup_GoCancelsContextAfterError(t *testing.T) {
	wantErr := errors.New("task failed")
	p := New(WithMaxWorkers(1), WithCapacity(1))
	t.Cleanup(p.Close)
	g, groupCtx := p.Group(context.Background())

	failed := make(chan struct{})
	g.Go(func(context.Context) error {
		close(failed)
		return wantErr
	})
	<-failed
	select {
	case <-groupCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("Go did not cancel the group context after an error")
	}

	var ran atomic.Bool
	g.Go(func(context.Context) error {
		ran.Store(true)
		return nil
	})
	if err := g.Wait(); !errors.Is(err, wantErr) {
		t.Fatalf("Wait() = %v, want %v", err, wantErr)
	}
	if ran.Load() {
		t.Fatal("Go submitted a task after the group context was canceled")
	}
}

func TestGroup_RunRecordsErrorWithoutCancelingContext(t *testing.T) {
	wantErr := errors.New("task failed")
	p := New(WithMaxWorkers(1), WithCapacity(1))
	t.Cleanup(p.Close)
	g, _ := p.Group(context.Background())

	g.Run(func(context.Context) error {
		return wantErr
	})

	var contextCanceled atomic.Bool
	g.Go(func(ctx context.Context) error {
		contextCanceled.Store(ctx.Err() != nil)
		return nil
	})
	if err := g.Wait(); !errors.Is(err, wantErr) {
		t.Fatalf("Wait() = %v, want %v", err, wantErr)
	}
	if contextCanceled.Load() {
		t.Fatal("Run canceled the group context after an error")
	}
}

func TestGroup_RecordsPoolClose(t *testing.T) {
	p := New()
	p.Close()
	closedGroup, _ := p.Group(context.Background())
	closedGroup.Go(func(context.Context) error { return nil })
	if err := closedGroup.Wait(); err != ErrPoolClosed {
		t.Fatalf("Wait() = %v, want %v", err, ErrPoolClosed)
	}
}

func FuzzGroup(f *testing.F) {
	for _, seed := range [][3]byte{{1, 0, 0}, {4, 1, 7}, {8, 15, 63}} {
		f.Add(seed[0], seed[1], seed[2])
	}

	f.Fuzz(func(t *testing.T, rawWorkers, rawCapacity, rawTaskCount byte) {
		p := New(
			WithMaxWorkers(int32(rawWorkers%8)+1),
			WithCapacity(int32(rawCapacity%16)),
		)
		g, _ := p.Group(context.Background())

		taskCount := int(rawTaskCount % 64)
		var completed atomic.Int32
		for i := 0; i < taskCount; i++ {
			g.Go(func(context.Context) error {
				completed.Add(1)
				return nil
			})
		}
		if err := g.Wait(); err != nil {
			t.Fatal(err)
		}
		p.Close()

		if got := completed.Load(); got != int32(taskCount) {
			t.Fatalf("completed %d tasks, want %d", got, taskCount)
		}
	})
}
