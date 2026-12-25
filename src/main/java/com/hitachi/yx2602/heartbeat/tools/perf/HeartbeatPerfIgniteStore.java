package com.hitachi.yx2602.heartbeat.tools.perf;

import com.hitachi.yx2602.heartbeat.*;
import com.hitachi.yx2602.heartbeat.monitor.HeartbeatDiagnostics;

import org.apache.ignite.Ignition;
import org.apache.ignite.binary.BinaryObject;
import org.apache.ignite.binary.BinaryObjectBuilder;
import org.apache.ignite.cache.CacheAtomicityMode;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.CacheWriteSynchronizationMode;
import org.apache.ignite.cache.QueryEntity;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.client.ClientCache;
import org.apache.ignite.client.ClientCacheConfiguration;
import org.apache.ignite.client.ClientException;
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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/** 性能压测专用存储：固定隔离到 PUBLIC.HB_STATE_PERF_TEST，绝不触碰生产表 HB_STATE 或 HB_STATE_TEST。 */
final class HeartbeatPerfIgniteStore implements AsyncHeartbeatWriter.Store {
    static final String TABLE = "HB_STATE_PERF_TEST";
    static final String CACHE = "HB_STATE_PERF_TEST";
    static final String VALUE_TYPE = "HeartbeatPerfRowV4";
    static final String KEY_TYPE = "HeartbeatPerfKeyV2";
    static final String CREATED_DATE_INDEX = "IDX_HB_STATE_PERF_TEST_CREATEDDATE";
    static final String EID_INDEX = "IDX_HB_STATE_PERF_TEST_EID";
    static final String INT_ID_INDEX = "IDX_HB_STATE_PERF_TEST_INTID";

    private final IgniteConfig config;
    private final HeartbeatDiagnostics diagnostics;
    private final int maxRecords;
    private IgniteClient client;
    private ClientCache<BinaryObject, BinaryObject> states;

    HeartbeatPerfIgniteStore(IgniteConfig config) {
        this(config, HeartbeatDiagnostics.disabled());
    }

    HeartbeatPerfIgniteStore(IgniteConfig config, HeartbeatDiagnostics diagnostics) {
        this.config = config;
        this.diagnostics = diagnostics;
        this.maxRecords = config.historyMaxRecords;
        config.requireAddresses();
        connect();
    }

    static String perfDdl() throws IOException {
        try (InputStream stream = HeartbeatPerfIgniteStore.class.getResourceAsStream("/sql/ignite2-heartbeat.sql")) {
            if (stream == null) throw new IOException("JAR缺少sql/ignite2-heartbeat.sql");
            String script = new String(stream.readAllBytes(), StandardCharsets.UTF_8).replaceAll("(?m)^--.*$", "").trim();
            if (!script.contains("CREATE TABLE IF NOT EXISTS PUBLIC.HB_STATE (")
                    || !script.contains("CACHE_NAME=HB_STATE,")) {
                throw new IOException("不识别的建表模板，拒绝执行");
            }
            script = script.replace("PUBLIC.HB_STATE", "PUBLIC." + TABLE)
                    .replace("CACHE_NAME=HB_STATE,", "CACHE_NAME=" + CACHE + ",")
                    .replace("IDX_HB_STATE_", "IDX_" + TABLE + "_")
                    .replace("VALUE_TYPE=" + IgniteHeartbeatStore.Schema.VALUE_TYPE, "VALUE_TYPE=" + VALUE_TYPE)
                    .replace("KEY_TYPE=" + IgniteHeartbeatStore.Schema.KEY_TYPE, "KEY_TYPE=" + KEY_TYPE);
            if (Pattern.compile("\\bHB_STATE\\b").matcher(script).find()
                    || Pattern.compile("\\bHB_STATE_TEST\\b").matcher(script).find()) {
                throw new IOException("压测DDL仍引用生产或测试表，拒绝执行");
            }
            return script;
        }
    }

    static void prepareAndClear(IgniteConfig config, boolean clearExisting) throws IOException {
        config.requireAddresses();
        try (IgniteClient client = connectRaw(config)) {
            ensureTable(client);
            if (clearExisting) {
                execute(client, "DELETE FROM PUBLIC.HB_STATE_PERF_TEST");
            }
        }
    }

    static long rowCount(IgniteConfig config) {
        config.requireAddresses();
        try (IgniteClient client = connectRaw(config);
             org.apache.ignite.cache.query.FieldsQueryCursor<List<?>> cursor = client.query(
                     new SqlFieldsQuery("SELECT COUNT(*) FROM PUBLIC.HB_STATE_PERF_TEST").setSchema("PUBLIC"))) {
            return ((Number) cursor.getAll().get(0).get(0)).longValue();
        }
    }

    private static IgniteClient connectRaw(IgniteConfig config) {
        ClientConfiguration connection = new ClientConfiguration()
                .setAddresses(Arrays.stream(config.addresses.split(",")).map(String::trim).toArray(String[]::new))
                .setTimeout(config.requestTimeoutMs)
                .setPartitionAwarenessEnabled(false)
                .setRetryPolicy(context -> false)
                .setSslMode(config.sslEnabled ? SslMode.REQUIRED : SslMode.DISABLED);
        if (!config.username.isEmpty()) connection.setUserName(config.username).setUserPassword(config.password);
        IgniteClient client = Ignition.startClient(connection);
        try {
            if (client.cluster().state() != ClusterState.ACTIVE) {
                throw new IllegalStateException("Ignite集群必须处于ACTIVE可写状态");
            }
            return client;
        } catch (RuntimeException error) {
            client.close();
            throw error;
        }
    }

    private static void ensureTable(IgniteClient client) throws IOException {
        String[] statements = perfDdl().split(";");
        if (!client.cacheNames().contains(CACHE)) {
            execute(client, statements[0]);
        }
        validateTable(client.cache(CACHE).getConfiguration());
        for (int i = 1; i < statements.length; i++) {
            if (!statements[i].trim().isEmpty()) execute(client, statements[i]);
        }
        validateIndexes(client);
    }

    private static void execute(IgniteClient client, String sql) {
        try (org.apache.ignite.cache.query.FieldsQueryCursor<List<?>> cursor =
                     client.query(new SqlFieldsQuery(sql).setSchema("PUBLIC"))) {
            cursor.getAll();
        }
    }

    private static void validateIndexes(IgniteClient client) {
        for (String[] index : new String[][]{{CREATED_DATE_INDEX, "CREATEDDATE"},
                {EID_INDEX, "EID"}, {INT_ID_INDEX, "INTID"}}) {
            try (org.apache.ignite.cache.query.FieldsQueryCursor<List<?>> cursor = client.query(new SqlFieldsQuery(
                    "SELECT INDEX_TYPE, COLUMNS FROM SYS.INDEXES WHERE CACHE_NAME=? AND INDEX_NAME=?")
                    .setArgs(CACHE, index[0]))) {
                List<List<?>> indexes = cursor.getAll();
                if (indexes.size() != 1 || !"SORTED".equals(indexes.get(0).get(0))
                        || !("\"" + index[1] + "\" ASC").equals(String.valueOf(indexes.get(0).get(1)).split(",", 2)[0].trim())) {
                    throw new IllegalStateException("压测表索引不匹配: " + index[0]);
                }
            }
        }
    }

    private static void validateTable(ClientCacheConfiguration config) {
        require(CACHE.equals(config.getName()), "缓存名=" + CACHE);
        require(config.getAtomicityMode() == CacheAtomicityMode.TRANSACTIONAL, "ATOMICITY=TRANSACTIONAL");
        require(config.getCacheMode() == CacheMode.PARTITIONED, "PARTITIONED");
        require(config.getWriteSynchronizationMode() == CacheWriteSynchronizationMode.FULL_SYNC, "FULL_SYNC");
        require("PUBLIC".equals(config.getSqlSchema()) || "\"PUBLIC\"".equals(config.getSqlSchema()),
                "SQL_SCHEMA=PUBLIC");
        require(config.getExpiryPolicy() == null, "禁止配置过期策略");
        QueryEntity[] entities = config.getQueryEntities();
        require(entities != null && entities.length == 1, "唯一QueryEntity");
        QueryEntity entity = entities[0];
        require(TABLE.equals(entity.getTableName()), "表名=" + TABLE);
        require(VALUE_TYPE.equals(entity.getValueType()), "VALUE_TYPE=" + VALUE_TYPE);
        require(KEY_TYPE.equals(entity.getKeyType()), "KEY_TYPE=" + KEY_TYPE);
        Map<String, String> expected = new LinkedHashMap<>();
        expected.put("EID", Long.class.getName());
        expected.put("SLOT", Integer.class.getName());
        IgniteHeartbeatStore.Schema.VALUE_FIELDS.forEach((column, type) -> expected.put(column, type.getName()));
        require(expected.equals(entity.getFields()), "字段结构与建表模板完全一致");
        require(new HashSet<>(Arrays.asList("EID", "SLOT")).equals(entity.getKeyFields()), "复合主键(EID,SLOT)");
        if (entity.getAliases() != null) entity.getAliases().forEach((field, alias) ->
                require(Objects.equals(field, alias), "禁止修改字段别名"));
    }

    private static void require(boolean valid, String requirement) {
        if (!valid) throw new IllegalStateException("压测表结构不匹配: " + TABLE + "，要求" + requirement);
    }

    private void connect() {
        long started = diagnostics.begin("connect");
        try {
            client = connectRaw(config);
            try {
                ensureTable(client);
                states = client.<BinaryObject, BinaryObject>cache(CACHE).withKeepBinary();
            } catch (IOException | RuntimeException error) {
                disconnect();
                throw new IllegalStateException("初始化压测表失败: " + error.getMessage(), error);
            }
        } finally {
            diagnostics.end("connect", started);
        }
    }

    @Override public int write(List<IgniteHeartbeatStore.Row> input) throws Exception {
        return writeBatch(input).acceptedRows;
    }

    @Override public AsyncHeartbeatWriter.WriteResult writeBatch(List<IgniteHeartbeatStore.Row> input) throws Exception {
        List<IgniteHeartbeatStore.Row> rows = new ArrayList<>(input);
        rows.sort(Comparator.comparingLong(row -> row.elevatorId));
        for (int attempt = 1; ; attempt++) {
            if (Thread.currentThread().isInterrupted()) throw new InterruptedException("Ignite perf writer cancelled");
            try {
                if (client == null) connect();
                return writeTransaction(rows);
            } catch (ClientException failure) {
                diagnostics.add("client_failures", 1);
                disconnect();
                if (attempt >= config.attempts) throw failure;
                diagnostics.add("retries", 1);
                long started = diagnostics.begin("retry_backoff");
                try { Thread.sleep(config.retryDelayMs); }
                finally { diagnostics.end("retry_backoff", started); }
            }
        }
    }

    private AsyncHeartbeatWriter.WriteResult writeTransaction(List<IgniteHeartbeatStore.Row> rows) {
        int accepted = 0;
        long acceptedMessageSixths = 0;
        diagnostics.add("transaction_attempts", 1);
        try (ClientTransaction tx = startTransaction()) {
            Map<BinaryObject, BinaryObject> pending = new LinkedHashMap<>();
            BinaryObject latestKey = null;
            BinaryObject previous = null;
            long elevatorId = 0;
            for (IgniteHeartbeatStore.Row row : rows) {
                if (latestKey == null || elevatorId != row.elevatorId) {
                    elevatorId = row.elevatorId;
                    latestKey = stateKey(elevatorId, IgniteHeartbeatStore.Schema.LATEST_SLOT);
                    long started = diagnostics.begin("latest_read");
                    try { previous = states.get(latestKey); }
                    finally { diagnostics.end("latest_read", started); }
                }
                if (previous != null && row.createdTimeMs <= (Long) previous.field("CREATED_TIME_MS")) continue;
                long sequence = previous == null ? 1 : Math.addExact((Long) previous.field("DB_SEQUENCE"), 1);
                BinaryObject value = value(row, sequence);
                BinaryObject key = stateKey(row.elevatorId, (int) ((sequence - 1) % maxRecords));
                pending.put(latestKey, value);
                pending.put(key, value);
                previous = value;
                accepted++;
                acceptedMessageSixths += row.sourceMessageSixths();
            }
            if (!pending.isEmpty()) {
                long started = diagnostics.begin("bulk_write");
                try { states.putAll(pending); }
                finally { diagnostics.end("bulk_write", started); }
            }
            long started = diagnostics.begin("commit");
            try { tx.commit(); }
            finally { diagnostics.end("commit", started); }
        } catch (RuntimeException error) {
            diagnostics.add("transaction_failures", 1);
            throw error;
        }
        return new AsyncHeartbeatWriter.WriteResult(accepted, acceptedMessageSixths);
    }

    private ClientTransaction startTransaction() {
        long started = diagnostics.begin("transaction_start");
        try {
            return client.transactions().txStart(TransactionConcurrency.PESSIMISTIC,
                    TransactionIsolation.REPEATABLE_READ, config.transactionTimeoutMs);
        } finally {
            diagnostics.end("transaction_start", started);
        }
    }

    private BinaryObject stateKey(long elevatorId, int slot) {
        return client.binary().builder(KEY_TYPE)
                .setField("EID", elevatorId, Long.class)
                .setField("SLOT", slot, Integer.class).build();
    }

    private BinaryObject value(IgniteHeartbeatStore.Row row, long sequence) {
        BinaryObjectBuilder builder = client.binary().builder(VALUE_TYPE);
        for (Map.Entry<String, Class<?>> field : IgniteHeartbeatStore.Schema.VALUE_FIELDS.entrySet()) {
            Object value;
            switch (field.getKey()) {
                case "DB_SEQUENCE": value = sequence; break;
                case "STORED_AT_MS": value = System.currentTimeMillis(); break;
                case "HISTORY_LIMIT": value = maxRecords; break;
                case "HISTORY_POLICY_VERSION": value = 0L; break;
                default: value = row.values.get(field.getKey());
            }
            setField(builder, field.getKey(), value, field.getValue());
        }
        return builder.build();
    }

    private static <T> void setField(BinaryObjectBuilder builder, String name, Object value, Class<T> type) {
        builder.setField(name, type.cast(value), type);
    }

    @Override public void close() { disconnect(); }

    private void disconnect() {
        if (client != null) { client.close(); client = null; }
    }
}
