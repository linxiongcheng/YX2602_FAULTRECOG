package com.hitachi.yx2602.heartbeat.tools.manual;

import com.hitachi.yx2602.heartbeat.*;
import com.hitachi.yx2602.heartbeat.monitor.HeartbeatDiagnostics;

import org.apache.ignite.Ignition;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.binary.BinaryObjectBuilder;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.QueryEntity;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.client.ClientCache;
import org.apache.ignite.client.ClientCacheConfiguration;
import org.apache.ignite.client.ClientTransaction;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.client.SslMode;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.transactions.TransactionConcurrency;
import org.apache.ignite.transactions.TransactionIsolation;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Test-only cache owner. No caller-supplied table names, production cache handles or DROP statements. */
final class HeartbeatTestIgniteStore implements AsyncHeartbeatWriter.Store {
    static final String TABLE = "HB_STATE_TEST";
    static final String CONTROL = "HB_STATE_TEST_CONTROL";
    static final String VALUE_TYPE = "HeartbeatTestRowV4", KEY_TYPE = "HeartbeatTestKeyV2";
    private final IgniteConfig config;
    private final String owner;
    private final IgniteClient client;
    private final HeartbeatDiagnostics diagnostics;
    private ClientCache<BinaryObject, BinaryObject> rows;

    HeartbeatTestIgniteStore(IgniteConfig config, String owner) {
        this(config, owner, HeartbeatDiagnostics.disabled());
    }

    HeartbeatTestIgniteStore(IgniteConfig config, String owner, HeartbeatDiagnostics diagnostics) {
        this.config = config; this.owner = owner; this.diagnostics = diagnostics;
        client = connect(config);
        try { requireOwner(); }
        catch (RuntimeException failure) { client.close(); throw failure; }
    }

    static IgniteClient connect(IgniteConfig config) {
        config.requireAddresses();
        ClientConfiguration settings = new ClientConfiguration().setAddresses(Arrays.stream(config.addresses.split(","))
                .map(String::trim).toArray(String[]::new)).setTimeout(config.requestTimeoutMs)
                .setPartitionAwarenessEnabled(false).setRetryPolicy(context -> false)
                .setSslMode(config.sslEnabled ? SslMode.REQUIRED : SslMode.DISABLED);
        if (!config.username.isEmpty()) settings.setUserName(config.username).setUserPassword(config.password);
        IgniteClient client = Ignition.startClient(settings);
        if (client.cluster().state() != ClusterState.ACTIVE) {
            client.close(); throw new IllegalStateException("Ignite必须处于ACTIVE状态");
        }
        return client;
    }

    static Lease acquire(IgniteConfig config, String action) {
        return new Lease(config, action);
    }

    void requireOwner() {
        if (owner == null || !client.cacheNames().contains(CONTROL)
                || !owner.equals(client.<String, String>cache(CONTROL).get("owner"))) {
            throw new IllegalStateException("测试表锁不存在或已丢失，停止测试操作");
        }
    }

    void prepareAndClear() throws IOException {
        requireOwner();
        for (String statement : testDdl().split(";")) {
            if (!statement.trim().isEmpty()) query(statement);
        }
        validate();
        rows = client.<BinaryObject, BinaryObject>cache(TABLE).withKeepBinary();
        // SQL DELETE is bounded to this literal test table. Never use a dynamically supplied identifier.
        query("DELETE FROM PUBLIC.HB_STATE_TEST");
    }

    static String testDdl() throws IOException {
        try (InputStream stream = HeartbeatTestIgniteStore.class.getResourceAsStream("/sql/ignite2-heartbeat.sql")) {
            if (stream == null) throw new IOException("JAR缺少心跳建表模板");
            String script = new String(stream.readAllBytes(), StandardCharsets.UTF_8).replaceAll("(?m)^--.*$", "");
            if (!script.contains("CREATE TABLE IF NOT EXISTS PUBLIC.HB_STATE (")
                    || !script.contains("CACHE_NAME=HB_STATE,")) throw new IOException("不识别的建表模板，拒绝执行");
            script = script.replace("PUBLIC.HB_STATE", "PUBLIC.HB_STATE_TEST")
                    .replace("CACHE_NAME=HB_STATE,", "CACHE_NAME=HB_STATE_TEST,")
                    .replace("IDX_HB_STATE_", "IDX_HB_STATE_TEST_")
                    .replace("VALUE_TYPE=" + IgniteHeartbeatStore.Schema.VALUE_TYPE, "VALUE_TYPE=" + VALUE_TYPE)
                    .replace("KEY_TYPE=" + IgniteHeartbeatStore.Schema.KEY_TYPE, "KEY_TYPE=" + KEY_TYPE);
            if (java.util.regex.Pattern.compile("\\bHB_STATE\\b").matcher(script).find()) {
                throw new IOException("测试DDL仍引用生产表，拒绝执行");
            }
            return script;
        }
    }

    void validate() {
        requireOwner();
        if (!client.cacheNames().contains(TABLE)) throw new IllegalStateException("缺少测试表HB_STATE_TEST");
        ClientCacheConfiguration cache = client.cache(TABLE).getConfiguration();
        QueryEntity[] entities = cache.getQueryEntities();
        if (!TABLE.equals(cache.getName()) || cache.getAtomicityMode() != CacheAtomicityMode.TRANSACTIONAL
                || !("PUBLIC".equals(cache.getSqlSchema()) || "\"PUBLIC\"".equals(cache.getSqlSchema()))
                || entities == null || entities.length != 1) {
            throw new IllegalStateException("测试表结构不匹配，拒绝清理或更新");
        }
        QueryEntity entity = entities[0];
        Map<String, String> expected = new LinkedHashMap<>();
        expected.put("EID", Long.class.getName()); expected.put("SLOT", Integer.class.getName());
        IgniteHeartbeatStore.Schema.VALUE_FIELDS.forEach((key, type) -> expected.put(key, type.getName()));
        if (!TABLE.equals(entity.getTableName()) || !VALUE_TYPE.equals(entity.getValueType())
                || !KEY_TYPE.equals(entity.getKeyType()) || !expected.equals(entity.getFields())
                || !new java.util.HashSet<>(Arrays.asList("EID", "SLOT")).equals(entity.getKeyFields())) {
            throw new IllegalStateException("HB_STATE_TEST不是本测试程序的结构，拒绝修改；请核对测试表");
        }
    }

    @Override public int write(List<IgniteHeartbeatStore.Row> input) {
        return writeBatch(input).acceptedRows;
    }

    @Override public AsyncHeartbeatWriter.WriteResult writeBatch(List<IgniteHeartbeatStore.Row> input) {
        requireOwner();
        if (rows == null) { validate(); rows = client.<BinaryObject, BinaryObject>cache(TABLE).withKeepBinary(); }
        List<IgniteHeartbeatStore.Row> batch = new ArrayList<>(input);
        batch.sort(Comparator.comparingLong(row -> row.elevatorId));
        int accepted = 0;
        long acceptedMessageSixths = 0;
        try (ClientTransaction tx = client.transactions().txStart(TransactionConcurrency.PESSIMISTIC,
                TransactionIsolation.REPEATABLE_READ, config.transactionTimeoutMs)) {
            Map<BinaryObject, BinaryObject> writes = new LinkedHashMap<>();
            Map<Long, BinaryObject> latest = new HashMap<>();
            for (IgniteHeartbeatStore.Row row : batch) {
                BinaryObject key = key(row.elevatorId, -1);
                BinaryObject previous;
                if (latest.containsKey(row.elevatorId)) previous = latest.get(row.elevatorId);
                else {
                    long started = diagnostics.begin("latest_read");
                    try { previous = rows.get(key); }
                    finally { diagnostics.end("latest_read", started); }
                }
                if (previous != null && row.createdTimeMs <= (Long) previous.field("CREATED_TIME_MS")) continue;
                long sequence = previous == null ? 1 : Math.addExact((Long) previous.field("DB_SEQUENCE"), 1);
                BinaryObject value = value(row, sequence);
                writes.put(key, value);
                writes.put(key(row.elevatorId, (int) ((sequence - 1) % HeartbeatTestTool.PER_ELEVATOR)), value);
                latest.put(row.elevatorId, value);
                accepted++;
                acceptedMessageSixths += row.sourceMessageSixths();
            }
            if (!writes.isEmpty()) {
                long started = diagnostics.begin("bulk_write");
                try { rows.putAll(writes); }
                finally { diagnostics.end("bulk_write", started); }
            }
            long started = diagnostics.begin("commit");
            try { tx.commit(); }
            finally { diagnostics.end("commit", started); }
        }
        return new AsyncHeartbeatWriter.WriteResult(accepted, acceptedMessageSixths);
    }

    private BinaryObject key(long id, int slot) {
        return client.binary().builder(KEY_TYPE).setField("EID", id, Long.class)
                .setField("SLOT", slot, Integer.class).build();
    }

    private BinaryObject value(IgniteHeartbeatStore.Row row, long sequence) {
        BinaryObjectBuilder builder = client.binary().builder(VALUE_TYPE);
        for (Map.Entry<String, Class<?>> field : IgniteHeartbeatStore.Schema.VALUE_FIELDS.entrySet()) {
            Object value = row.values.get(field.getKey());
            switch (field.getKey()) {
                case "DB_SEQUENCE": value = sequence; break;
                case "HISTORY_LIMIT": value = HeartbeatTestTool.PER_ELEVATOR; break;
                case "HISTORY_POLICY_VERSION": value = 0L; break;
                case "STORED_AT_MS": value = System.currentTimeMillis(); break;
                default: break;
            }
            set(builder, field.getKey(), value, field.getValue());
        }
        return builder.build();
    }

    private static <T> void set(BinaryObjectBuilder builder, String name, Object value, Class<T> type) {
        builder.setField(name, type.cast(value), type);
    }

    long advanceTime() {
        validate();
        // One test-only DML updates both representations; no other column or production cache is touched.
        return ((Number) query("UPDATE PUBLIC.HB_STATE_TEST SET CREATEDDATE=DATEADD('SECOND',30,CREATEDDATE), "
                + "CREATED_TIME_MS=CREATED_TIME_MS+30000").get(0).get(0)).longValue();
    }

    void verifyCount(int elevators) {
        long latest = ((Number) query("SELECT COUNT(*) FROM PUBLIC.HB_STATE_TEST WHERE SLOT=-1").get(0).get(0)).longValue();
        long history = ((Number) query("SELECT COUNT(*) FROM PUBLIC.HB_STATE_TEST WHERE SLOT>=0").get(0).get(0)).longValue();
        if (latest != elevators || history != (long) elevators * HeartbeatTestTool.PER_ELEVATOR) {
            throw new IllegalStateException("测试导入条数不完整: latest=" + latest + ", history=" + history);
        }
    }

    List<List<?>> query(String statement) {
        try (org.apache.ignite.cache.query.FieldsQueryCursor<List<?>> cursor =
                     client.query(new SqlFieldsQuery(statement).setSchema("PUBLIC"))) {
            return cursor.getAll();
        }
    }

    @Override public void close() { client.close(); }

    static final class Lease implements AutoCloseable {
        private static final Path PROC = Path.of("/proc");
        private static final Pattern CONTAINER = Pattern.compile("container_(?:e[0-9]+_)?([0-9]+_[0-9]+)_[0-9]+_[0-9]+");
        private static final Pattern APPLICATION = Pattern.compile("application_[0-9]+_[0-9]+");
        private static final Pattern PID = Pattern.compile("[1-9][0-9]*");

        static String newToken(String action) {
            String nonce = UUID.randomUUID().toString();
            if ("file-import".equals(action)) {
                String app = yarnApplication(System.getenv("CONTAINER_ID"));
                if (app != null) return action + ":yarn:" + app + ":" + nonce;
            }
            if ("advance-time".equals(action)) {
                String machine = localIdentity();
                if (machine != null) return action + ":local:" + machine + ":" + ProcessHandle.current().pid() + ":" + nonce;
            }
            return action + ":" + nonce;
        }

        static String yarnApplication(String containerId) {
            if (containerId == null) return null;
            Matcher match = CONTAINER.matcher(containerId);
            return match.matches() ? "application_" + match.group(1) : null;
        }

        static boolean hasExited(String token) {
            String[] fields = token.split(":", -1);
            if (fields.length == 4 && "file-import".equals(fields[0]) && "yarn".equals(fields[1])
                    && APPLICATION.matcher(fields[2]).matches()) {
                return yarnFinished(fields[2]);
            }
            if (fields.length != 5 || !"advance-time".equals(fields[0]) || !"local".equals(fields[1])
                    || !PID.matcher(fields[3]).matches()) return false;
            String machine = localIdentity();
            return machine != null && machine.equals(fields[2]) && Files.notExists(PROC.resolve(fields[3]));
        }

        private static String localIdentity() {
            try {
                String bootId = Files.readString(PROC.resolve("sys/kernel/random/boot_id")).trim();
                Object namespace = Files.getAttribute(PROC.resolve("self/ns/pid"), "unix:ino");
                Object user = Files.getAttribute(PROC.resolve("self"), "unix:uid");
                if (!bootId.isEmpty()) return bootId + "/" + namespace + "/" + user;
            } catch (IOException | UnsupportedOperationException | SecurityException unavailable) {
                // Linux process ownership cannot be determined here.
            }
            return null;
        }

        private static boolean yarnFinished(String application) {
            Path report = null;
            Process command = null;
            try {
                report = Files.createTempFile("heartbeat-test-yarn-", ".log");
                command = new ProcessBuilder("yarn", "application", "-status", application)
                        .redirectErrorStream(true).redirectOutput(report.toFile()).start();
                return command.waitFor(15, TimeUnit.SECONDS) && command.exitValue() == 0
                        && yarnFinished(application, Files.readString(report));
            } catch (IOException unavailable) {
                return false;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return false;
            } finally {
                if (command != null && command.isAlive()) command.destroyForcibly();
                if (report != null) {
                    try { Files.deleteIfExists(report); }
                    catch (IOException ignored) { report.toFile().deleteOnExit(); }
                }
            }
        }

        static boolean yarnFinished(String application, String report) {
            String reportedId = null;
            String state = null;
            for (String line : report.split("\\R")) {
                String[] field = line.trim().split(":", 2);
                if (field.length != 2) continue;
                String value = field[1].trim();
                if ("Application-Id".equals(field[0].trim())) reportedId = value;
                if ("State".equals(field[0].trim())) state = value;
            }
            return application.equals(reportedId) && ("FINISHED".equals(state) || "FAILED".equals(state) || "KILLED".equals(state));
        }

        final String token;
        private final IgniteClient client;
        private final Thread shutdown;
        private boolean closed;

        Lease(IgniteConfig config, String action) {
            client = connect(config);
            token = newToken(action);
            try {
                ClientCache<String, String> control = client.getOrCreateCache(new ClientCacheConfiguration()
                        .setName(CONTROL).setAtomicityMode(CacheAtomicityMode.ATOMIC).setCacheMode(CacheMode.PARTITIONED));
                if (!control.putIfAbsent("owner", token)) {
                    throw new IllegalStateException("测试表已被另一个程序占用，请检查正在运行的测试任务");
                }
            } catch (RuntimeException failure) { client.close(); throw failure; }
            shutdown = new Thread(this::release, "heartbeat-test-release-lock");
            Runtime.getRuntime().addShutdownHook(shutdown);
        }

        private synchronized void release() {
            if (closed) return;
            closed = true;
            try {
                if (client.cacheNames().contains(CONTROL)) client.<String, String>cache(CONTROL).remove("owner", token);
            } finally { client.close(); }
        }

        @Override public void close() {
            try { release(); }
            finally { try { Runtime.getRuntime().removeShutdownHook(shutdown); } catch (IllegalStateException stopping) { /* JVM shutdown. */ } }
        }
    }

    static void recoverLock(IgniteConfig config) {
        if (recoverLock(config, Lease::hasExited)) {
            System.out.println("已自动释放退出程序留下的测试表锁");
        }
    }

    static boolean recoverLock(IgniteConfig config, Predicate<String> checkExited) {
        try (IgniteClient client = connect(config)) {
            if (!client.cacheNames().contains(CONTROL)) return false;
            ClientCache<String, String> control = client.cache(CONTROL);
            String owner = control.get("owner");
            if (owner == null) return false;
            if (!checkExited.test(owner)) {
                // The holder may have exited normally while its status was being checked.
                if (control.get("owner") == null) return false;
                throw new IllegalStateException("测试表仍被占用或无法确认持有者已退出。"
                        + "确认所有测试程序停止后可运行 heartbeat-test.sh release-lock --confirm-stopped。");
            }
            if (control.remove("owner", owner)) return true;
            if (control.get("owner") != null) throw new IllegalStateException("测试表锁已被另一个程序取得，请检查运行状态");
            return false;
        }
    }

    static void releaseStaleLock(IgniteConfig config) {
        recoverLock(config, owner -> true);
    }
}
