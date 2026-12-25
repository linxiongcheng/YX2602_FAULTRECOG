package com.hitachi.yx2602.heartbeat;

import com.hitachi.yx2602.heartbeat.monitor.HeartbeatDiagnostics;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/** 有界队列异步批量写库，通过先进先出的屏障确保数据库提交完成后才确认 Flink 检查点。 */
public final class AsyncHeartbeatWriter implements AutoCloseable {
    private final IgniteConfig config;
    private final Store store;
    private final ArrayBlockingQueue<Object> queue;
    private final Thread worker;
    private final HeartbeatDiagnostics diagnostics;
    private volatile Throwable failure;
    private volatile boolean stopped;
    final AtomicLong committed = new AtomicLong(), skipped = new AtomicLong();
    final AtomicLong completedBatches = new AtomicLong(), writeTimeMs = new AtomicLong();
    final AtomicLong lastBatchSize = new AtomicLong(), lastBatchDurationMs = new AtomicLong();
    final AtomicLong lastCommitAtMs = new AtomicLong();

    public AsyncHeartbeatWriter(IgniteConfig config, Store store) {
        this(config, store, HeartbeatDiagnostics.disabled());
    }

    public AsyncHeartbeatWriter(IgniteConfig config, Store store, HeartbeatDiagnostics diagnostics) {
        this.config = config;
        this.store = store;
        this.diagnostics = diagnostics;
        queue = new ArrayBlockingQueue<>(config.queueCapacity);
        diagnostics.gauge("queued", this::queued);
        diagnostics.gauge("queue_capacity", () -> config.queueCapacity);
        diagnostics.gauge("committed_total", committed::get);
        diagnostics.gauge("skipped_total", skipped::get);
        diagnostics.gauge("last_commit_at_ms", lastCommitAtMs::get);
        diagnostics.gauge("writer_failed", () -> failure == null ? 0 : 1);
        diagnostics.addSixths("batch_messages", 0);
        diagnostics.addSixths("processed_messages", 0);
        diagnostics.addSixths("committed_messages", 0);
        diagnostics.addSixths("skipped_messages", 0);
        worker = new Thread(this::run, "heartbeat-ignite-writer");
        worker.setDaemon(true);
        worker.start();
    }

    public void submit(ElevatorUpdate update) throws Exception {
        // 入队前复制字段，避免 Flink 复用或后续修改原对象影响后台线程写入。
        long copied = diagnostics.begin("snapshot_copy");
        IgniteHeartbeatStore.Row row;
        try { row = IgniteHeartbeatStore.Row.copyOf(update); }
        finally { diagnostics.end("snapshot_copy", copied); }
        long started = diagnostics.begin("enqueue");
        try { enqueue(row, deadline()); }
        finally { diagnostics.end("enqueue", started); }
    }

    public void flush() throws Exception {
        long deadline = deadline();
        // 屏障与数据共用队列；后台线程只有提交完屏障之前的数据，才解除等待。
        CountDownLatch barrier = new CountDownLatch(1);
        enqueue(barrier, deadline);
        while (true) {
            checkHealthy();
            if (barrier.await(100, TimeUnit.MILLISECONDS)) { checkHealthy(); return; }
            checkDeadline(deadline);
        }
    }

    int queued() { return queue.size(); }

    private void enqueue(Object entry, long deadline) throws Exception {
        // 队列满时阻塞上游形成背压，并持续检查后台异常和超时，避免无限积压。
        while (true) {
            checkHealthy();
            if (queue.offer(entry, 100, TimeUnit.MILLISECONDS)) { checkHealthy(); return; }
            checkDeadline(deadline);
        }
    }

    private void run() {
        try {
            while (!stopped) {
                Object first = queue.take();
                if (first instanceof CountDownLatch) { ((CountDownLatch) first).countDown(); continue; }
                List<IgniteHeartbeatStore.Row> batch = new ArrayList<>(config.batchSize);
                batch.add((IgniteHeartbeatStore.Row) first);
                CountDownLatch barrier = null;
                long until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.lingerMs);
                while (batch.size() < config.batchSize) {
                    long remaining = until - System.nanoTime();
                    if (remaining <= 0) break;
                    Object next = queue.poll(remaining, TimeUnit.NANOSECONDS);
                    if (next == null) break;
                    if (next instanceof CountDownLatch) { barrier = (CountDownLatch) next; break; }
                    batch.add((IgniteHeartbeatStore.Row) next);
                }
                if (stopped) break;
                // write 返回代表事务已提交；若失败则由 failure 传回 Flink，不能提前确认屏障。
                long started = System.nanoTime();
                long batchMessageSixths = 0;
                for (IgniteHeartbeatStore.Row row : batch) batchMessageSixths += row.sourceMessageSixths();
                diagnostics.add("batch_records", batch.size());
                diagnostics.addSixths("batch_messages", batchMessageSixths);
                long now = System.currentTimeMillis();
                if (diagnostics.enabled()) for (IgniteHeartbeatStore.Row row : batch) {
                    diagnostics.sampleMs("buffer_wait", TimeUnit.NANOSECONDS.toMillis(started - row.bufferedAtNanos));
                    diagnostics.sampleMs("created_age_before_write", now - row.createdTimeMs);
                }
                long measured = diagnostics.begin("batch_write");
                WriteResult result;
                try { result = store.writeBatch(batch); }
                finally { diagnostics.end("batch_write", measured); }
                int accepted = result.acceptedRows;
                long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
                committed.addAndGet(accepted);
                skipped.addAndGet(batch.size() - accepted);
                writeTimeMs.addAndGet(elapsedMs);
                lastBatchSize.set(batch.size());
                lastBatchDurationMs.set(elapsedMs);
                lastCommitAtMs.set(System.currentTimeMillis());
                completedBatches.incrementAndGet();
                diagnostics.add("committed", accepted);
                diagnostics.add("skipped", batch.size() - accepted);
                diagnostics.addSixths("processed_messages", batchMessageSixths);
                diagnostics.addSixths("committed_messages", result.acceptedMessageSixths);
                diagnostics.addSixths("skipped_messages", Math.max(0, batchMessageSixths - result.acceptedMessageSixths));
                diagnostics.add("batches", 1);
                now = System.currentTimeMillis();
                if (diagnostics.enabled()) for (IgniteHeartbeatStore.Row row : batch) {
                    diagnostics.sampleMs("created_age_after_batch", now - row.createdTimeMs);
                }
                if (barrier != null) barrier.countDown();
            }
        } catch (Throwable error) {
            failure = error;
            diagnostics.add("writer_failures", 1);
        } finally {
            try { store.close(); }
            catch (Throwable error) { if (failure == null) failure = error; }
        }
    }

    private long deadline() { return System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(config.flushTimeoutMs); }

    private void checkDeadline(long deadline) throws IOException {
        if (System.nanoTime() >= deadline) throw new IOException("Ignite写入等待超时，触发Flink恢复");
    }

    private void checkHealthy() throws IOException {
        if (failure != null) throw new IOException("Ignite异步写入失败，触发Flink恢复", failure);
        if (stopped) throw new IOException("Ignite writer is closed");
    }

    @Override public void close() throws InterruptedException {
        // 取消时不主动刷出剩余队列；正常结束由 finish 刷出，失败恢复依靠重放和数据库幂等判断。
        stopped = true;
        worker.interrupt();
        worker.join(config.requestTimeoutMs + (long) config.transactionTimeoutMs + 1000);
        if (worker.isAlive()) throw new IllegalStateException("Ignite writer未在超时内停止");
        queue.clear();
    }

    public static final class WriteResult {
        public final int acceptedRows;
        public final long acceptedMessageSixths;

        public WriteResult(int acceptedRows, long acceptedMessageSixths) {
            this.acceptedRows = acceptedRows;
            this.acceptedMessageSixths = acceptedMessageSixths;
        }
    }

    /** 一批数据必须等数据库事务提交后才能返回成功，返回值为实际接受的记录数。 */
    public interface Store extends AutoCloseable {
        int write(List<IgniteHeartbeatStore.Row> rows) throws Exception;
        default WriteResult writeBatch(List<IgniteHeartbeatStore.Row> rows) throws Exception {
            int accepted = write(rows);
            long totalSixths = 0;
            for (IgniteHeartbeatStore.Row row : rows) totalSixths += row.sourceMessageSixths();
            if (accepted <= 0 || rows.isEmpty()) return new WriteResult(Math.max(0, accepted), 0);
            if (accepted >= rows.size()) return new WriteResult(accepted, totalSixths);
            return new WriteResult(accepted, Math.round(totalSixths * (double) accepted / rows.size()));
        }
        @Override void close();
    }
}
