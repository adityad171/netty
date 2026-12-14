/*
 * Copyright 2026 The Netty Project
 *
 * The Netty Project licenses this file to you under the Apache License,
 * version 2.0 (the "License"); you may not use this file except in compliance
 * with the License. You may obtain a copy of the License at:
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */
package io.netty.microbench.buffer;

import io.netty.buffer.AdaptiveByteBufAllocator;
import io.netty.buffer.ByteBuf;
import io.netty.microbench.util.AbstractMicrobenchmark;
import org.openjdk.jmh.annotations.AuxCounters;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.util.Random;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Measures the direct memory that {@link AdaptiveByteBufAllocator} keeps for buffers of {@code size} bytes, which
 * use the shared buddy chunk cache. Every value is {@link AdaptiveByteBufAllocator#usedDirectMemory()} in MiB, from
 * a new allocator.
 * <p>
 * {@code burstThenLoad}: {@code threads} threads allocate {@value #BURST_BUFFERS} buffers between them, wait until
 * all are allocated, and release them all ({@code afterBurstMiB}). Then {@code threads} threads start together and
 * each allocates and releases one buffer, {@code loadIterations} times in a row with no pause
 * ({@code afterLoadMiB}). If {@code loadOnBurstThreads} is true, the burst threads run this load; otherwise new
 * threads do, after the burst threads have ended.
 * <p>
 * {@code steadyLoad}: {@code threads} threads keep {@value #STEADY_LIVE_BUFFERS} buffers live between them. Each
 * thread releases a random one of its buffers and allocates a new one, {@value #STEADY_REPLACEMENTS} times.
 * {@code peakMiB} is the highest value seen, read every 64 replacements.
 */
@BenchmarkMode(Mode.SingleShotTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
// JMH sums @AuxCounters over iterations and forks, so each value must come from a single run.
@Warmup(iterations = 0)
@Measurement(iterations = 1)
// Caps the buddy chunk cache (CHUNK_REUSE_QUEUE) at 32 chunks on any machine.
@Fork(value = 1, jvmArgsAppend = "-XX:ActiveProcessorCount=16")
public class AdaptiveByteBufAllocatorBuddyCacheBenchmark extends AbstractMicrobenchmark {
    private static final int BURST_BUFFERS = 1024;
    private static final int STEADY_LIVE_BUFFERS = 512;
    private static final int STEADY_REPLACEMENTS = 200000;
    private static final double MIB = 1024 * 1024;

    @Param("102400")
    public int size;

    @Param({ "1", "32" })
    public int threads;

    public AdaptiveByteBufAllocatorBuddyCacheBenchmark() {
        super(true, true);
    }

    @State(Scope.Thread)
    public static class PostBurstLoad {
        @Param("100000")
        public int loadIterations;

        @Param({ "true", "false" })
        public boolean loadOnBurstThreads;
    }

    @State(Scope.Thread)
    @AuxCounters(AuxCounters.Type.EVENTS)
    public static class BurstMemory {
        public double afterBurstMiB;
        public double afterLoadMiB;
    }

    @State(Scope.Thread)
    @AuxCounters(AuxCounters.Type.EVENTS)
    public static class SteadyMemory {
        public double peakMiB;
    }

    @Benchmark
    public void burstThenLoad(final PostBurstLoad load, BurstMemory memory) throws InterruptedException {
        final AdaptiveByteBufAllocator allocator = new AdaptiveByteBufAllocator(true);
        final CyclicBarrier phase = new CyclicBarrier(threads + 1);
        final Runnable loadTask = new Runnable() {
            @Override
            public void run() {
                await(phase);
                for (int i = 0; i < load.loadIterations; i++) {
                    allocator.directBuffer(size).release();
                }
            }
        };
        Thread[] burstThreads = start(new Runnable() {
            @Override
            public void run() {
                ByteBuf[] bufs = new ByteBuf[BURST_BUFFERS / threads];
                for (int i = 0; i < bufs.length; i++) {
                    bufs[i] = allocator.directBuffer(size);
                }
                await(phase);
                for (ByteBuf buf : bufs) {
                    buf.release();
                }
                await(phase);
                if (load.loadOnBurstThreads) {
                    loadTask.run();
                }
            }
        });
        await(phase);
        await(phase);
        memory.afterBurstMiB = usedDirectMiB(allocator);
        Thread[] loadThreads = burstThreads;
        if (!load.loadOnBurstThreads) {
            join(burstThreads);
            loadThreads = start(loadTask);
        }
        await(phase);
        join(loadThreads);
        memory.afterLoadMiB = usedDirectMiB(allocator);
    }

    @Benchmark
    public void steadyLoad(SteadyMemory memory) throws InterruptedException {
        final AdaptiveByteBufAllocator allocator = new AdaptiveByteBufAllocator(true);
        final double[] peaks = new double[threads];
        final AtomicInteger nextId = new AtomicInteger();
        join(start(new Runnable() {
            @Override
            public void run() {
                int id = nextId.getAndIncrement();
                Random random = new Random(id);
                ByteBuf[] live = new ByteBuf[STEADY_LIVE_BUFFERS / threads];
                for (int i = 0; i < live.length; i++) {
                    live[i] = allocator.directBuffer(size);
                }
                for (int i = 0; i < STEADY_REPLACEMENTS; i++) {
                    int index = random.nextInt(live.length);
                    live[index].release();
                    live[index] = allocator.directBuffer(size);
                    if ((i & 63) == 0) {
                        peaks[id] = Math.max(peaks[id], usedDirectMiB(allocator));
                    }
                }
                for (ByteBuf buf : live) {
                    buf.release();
                }
            }
        }));
        for (double peak : peaks) {
            memory.peakMiB = Math.max(memory.peakMiB, peak);
        }
    }

    private Thread[] start(Runnable task) {
        Thread[] started = new Thread[threads];
        for (int i = 0; i < started.length; i++) {
            started[i] = new Thread(task);
            started[i].start();
        }
        return started;
    }

    private static void join(Thread[] started) throws InterruptedException {
        for (Thread thread : started) {
            thread.join();
        }
    }

    private static void await(CyclicBarrier barrier) {
        try {
            barrier.await();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static double usedDirectMiB(AdaptiveByteBufAllocator allocator) {
        return allocator.usedDirectMemory() / MIB;
    }
}
