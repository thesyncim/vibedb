package migrationbudget

import (
	"context"
	"testing"
)

func benchConfig() Config {
	limit := RateLimit{BytesPerSecond: 1 << 36, BurstBytes: 1 << 30}
	return Config{
		MaxActive:      64,
		BufferBytes:    1 << 24,
		CPU:            limit,
		DiskRead:       limit,
		DiskWrite:      limit,
		NetworkSend:    limit,
		NetworkReceive: limit,
	}
}

func BenchmarkPressureStatusParallel(b *testing.B) {
	budget, err := New(benchConfig())
	if err != nil {
		b.Fatal(err)
	}
	defer budget.Close()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if budget.Pressure().Paused {
				b.Fatal("unexpected pause")
			}
		}
	})
}

func BenchmarkWaitPressureParallel(b *testing.B) {
	budget, err := New(benchConfig())
	if err != nil {
		b.Fatal(err)
	}
	defer budget.Close()
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := budget.WaitPressure(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkConsumeCPU(b *testing.B) {
	budget, err := New(benchConfig())
	if err != nil {
		b.Fatal(err)
	}
	defer budget.Close()
	ctx := context.Background()
	cost := Cost{CPU: 64}
	b.ReportAllocs()
	for b.Loop() {
		if err := budget.Consume(ctx, cost); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkConsumeCPUParallel(b *testing.B) {
	budget, err := New(benchConfig())
	if err != nil {
		b.Fatal(err)
	}
	defer budget.Close()
	ctx := context.Background()
	cost := Cost{CPU: 64}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := budget.Consume(ctx, cost); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkConsumeChunkCPU(b *testing.B) {
	budget, err := New(benchConfig())
	if err != nil {
		b.Fatal(err)
	}
	defer budget.Close()
	ctx := context.Background()
	cost := Cost{CPU: 64}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := budget.ConsumeChunk(ctx, cost); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkConcurrencyTryAcquireReleaseSplit(b *testing.B) {
	conc, err := NewConcurrencyBudget(ConcurrencyPolicy{
		MaxClusterSplits:   64,
		MaxPerTableSplits:  64,
		MaxClusterMoves:    64,
		MaxPerNodeMoves:    64,
		MaxTotalOperations: 64,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer conc.Close()
	b.ReportAllocs()
	for b.Loop() {
		lease, err := conc.TryAcquireSplit("orders")
		if err != nil {
			b.Fatal(err)
		}
		lease.Release()
	}
}

func BenchmarkAcquireReleaseBuffer(b *testing.B) {
	budget, err := New(benchConfig())
	if err != nil {
		b.Fatal(err)
	}
	defer budget.Close()
	ctx := context.Background()
	b.ReportAllocs()
	for b.Loop() {
		lease, err := budget.AcquireBuffer(ctx, 4096)
		if err != nil {
			b.Fatal(err)
		}
		lease.Release()
	}
}
