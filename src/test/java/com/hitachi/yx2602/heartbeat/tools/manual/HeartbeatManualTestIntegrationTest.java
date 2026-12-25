package com.hitachi.yx2602.heartbeat.tools.manual;

import com.hitachi.yx2602.heartbeat.*;

import org.apache.ignite.Ignite;
import org.apache.ignite.Ignition;
import org.apache.ignite.cache.query.SqlFieldsQuery;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.configuration.ClientConnectorConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.logger.NullLogger;
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(90)
class HeartbeatManualTestIntegrationTest {
    @TempDir static Path directory;
    private static Ignite server;
    private static ReaderConfig config;
    private static Path configFile;
    private static List<List<?>> productionBefore;

    @BeforeAll static void start() throws Exception {
        IgniteConfiguration settings = new IgniteConfiguration().setIgniteInstanceName("manual-heartbeat-test")
                .setLocalHost("127.0.0.1").setConsistentId("manual-heartbeat-node")
                .setWorkDirectory(directory.resolve("work").toString()).setGridLogger(new NullLogger()).setMetricsLogFrequency(0)
                .setPublicThreadPoolSize(2).setSystemThreadPoolSize(2).setStripedPoolSize(2).setQueryThreadPoolSize(2)
                .setServiceThreadPoolSize(2).setAsyncCallbackPoolSize(2).setDataStreamerThreadPoolSize(2).setRebalanceThreadPoolSize(1)
                .setClientConnectorConfiguration(new ClientConnectorConfiguration().setHost("127.0.0.1")
                        .setPort(10993).setPortRange(0).setThreadPoolSize(2))
                .setCommunicationSpi(new TcpCommunicationSpi().setLocalPort(47193).setSelectorsCount(1))
                .setDiscoverySpi(new TcpDiscoverySpi().setLocalPort(47593).setIpFinder(new TcpDiscoveryVmIpFinder()
                        .setAddresses(Collections.singletonList("127.0.0.1:47593"))))
                .setDataStorageConfiguration(new DataStorageConfiguration().setDefaultDataRegionConfiguration(
                        new DataRegionConfiguration().setPersistenceEnabled(false).setInitialSize(32L << 20).setMaxSize(128L << 20)));
        server = Ignition.start(settings); server.cluster().state(ClusterState.ACTIVE);
        Properties properties = ReaderConfigTest.properties();
        properties.setProperty("ignite.addresses", "127.0.0.1:10993");
        properties.setProperty("monitor.log.interval.ms", "0");
        properties.setProperty("parallelism", "2");
        properties.setProperty("checkpoint.storage", directory.resolve("checkpoints").toUri().toString());
        configFile = directory.resolve("local.properties");
        try (java.io.Writer writer = Files.newBufferedWriter(configFile, StandardCharsets.UTF_8)) { properties.store(writer, null); }
        config = ReaderConfig.from(properties, key -> null);
        try (IgniteHeartbeatStore production = new IgniteHeartbeatStore(config.ignite)) {
            production.write(Collections.singletonList(IgniteHeartbeatStore.Row.copyOf(update(900001, 1000000, 17))));
        }
        productionBefore = query("SELECT * FROM PUBLIC.HB_STATE ORDER BY EID,SLOT");
    }

    @AfterEach void unchangedProduction() {
        assertEquals(productionBefore, query("SELECT * FROM PUBLIC.HB_STATE ORDER BY EID,SLOT"));
        HeartbeatTestIgniteStore.releaseStaleLock(config.ignite);
    }

    @AfterAll static void stop() { if (server != null) server.close(); }

    private static List<List<?>> query(String sql) {
        try (org.apache.ignite.cache.query.FieldsQueryCursor<List<?>> cursor = server.getOrCreateCache("manual-test-sql")
                .query(new SqlFieldsQuery(sql).setSchema("PUBLIC"))) { return cursor.getAll(); }
    }

    private static ElevatorUpdate update(long id, long time, long floor) {
        ElevatorUpdate update = new ElevatorUpdate(); update.elevatorId = id; update.createdTimeMs = time;
        update.state = new ElevatorState(); update.state.floor = floor; update.historySequence = 1;
        return update;
    }

    @Test void boundedFlinkImports1000ElevatorsAndTimeUpdateChangesOnlyTwoColumns() throws Exception {
        Path data = directory.resolve("data.txt");
        long original = System.currentTimeMillis() - 3600000;
        try (HeartbeatTestTool.Sampler sampler = new HeartbeatTestTool.Sampler(data, config, 1000)) {
            long offset = 0;
            for (int id = 1; id <= 1000; id += 2) for (int item = 9; item >= 0; item--) {
                String ports = ",\"EId2\":" + (id + 1) + ",\"Floor2\":17";
                if (id == 1 && item == 1) ports += ",\"EId3\":2001,\"Floor3\":18";
                if (id == 1 && item == 0) ports += ",\"EId3\":2002,\"Speed3\":\"bad\"";
                String payload = HeartbeatTestToolTest.payload(original + item * 1000, id, item).replace("}", ports + "}");
                sampler.add(new RawHeartbeat(payload.getBytes(StandardCharsets.UTF_8), null, "heartbeat3", 0, offset++, original),
                        original + 10000);
            }
            assertEquals(5000, sampler.finish());
        }
        try (HeartbeatTestIgniteStore.Lease lease = HeartbeatTestIgniteStore.acquire(config.ignite, "old-test");
             HeartbeatTestIgniteStore store = new HeartbeatTestIgniteStore(config.ignite, lease.token)) {
            store.prepareAndClear();
            store.write(Collections.singletonList(IgniteHeartbeatStore.Row.copyOf(update(8888, original, 5))));
        }
        HeartbeatFileTestJob.main(new String[]{"--config", configFile.toString(), "--data", data.toString()});
        assertEquals(0L, query("SELECT COUNT(*) FROM PUBLIC.HB_STATE_TEST WHERE EID=8888").get(0).get(0));
        assertEquals(11000L, query("SELECT COUNT(*) FROM PUBLIC.HB_STATE_TEST").get(0).get(0));
        assertEquals(0L, query("SELECT COUNT(*) FROM PUBLIC.HB_STATE_TEST WHERE EID IN (2001,2002)").get(0).get(0));
        assertEquals(11L, query("SELECT COUNT(*) FROM PUBLIC.HB_STATE_TEST WHERE EID=2 AND FLOOR=17").get(0).get(0));
        assertEquals(new Timestamp(original), query("SELECT MIN(CREATEDDATE) FROM PUBLIC.HB_STATE_TEST").get(0).get(0));
        List<String> otherFields = new ArrayList<>(IgniteHeartbeatStore.Schema.VALUE_FIELDS.keySet());
        otherFields.removeAll(Arrays.asList("CREATEDDATE", "CREATED_TIME_MS"));
        String select = "SELECT EID,SLOT,CREATEDDATE,CREATED_TIME_MS," + String.join(",", otherFields)
                + " FROM PUBLIC.HB_STATE_TEST ORDER BY EID,SLOT";
        List<List<?>> before = query(select);
        try (HeartbeatTestIgniteStore.Lease lease = HeartbeatTestIgniteStore.acquire(config.ignite, "advance");
             HeartbeatTestIgniteStore store = new HeartbeatTestIgniteStore(config.ignite, lease.token)) {
            assertEquals(11000, store.advanceTime());
            List<List<?>> after = query(select);
            for (int i = 0; i < before.size(); i++) {
                assertEquals(before.get(i).subList(0, 2), after.get(i).subList(0, 2));
                assertEquals(((Timestamp) before.get(i).get(2)).getTime() + 30000, ((Timestamp) after.get(i).get(2)).getTime());
                assertEquals((Long) before.get(i).get(3) + 30000, after.get(i).get(3));
                assertEquals(before.get(i).subList(4, before.get(i).size()), after.get(i).subList(4, after.get(i).size()));
            }
            assertEquals(11000, store.advanceTime());
            assertEquals(new Timestamp(original + 60000), query("SELECT MIN(CREATEDDATE) FROM PUBLIC.HB_STATE_TEST").get(0).get(0));
        }
    }

    @Test void incompleteFileDoesNotClearExistingTestData() throws Exception {
        try (HeartbeatTestIgniteStore.Lease lease = HeartbeatTestIgniteStore.acquire(config.ignite, "fixture");
             HeartbeatTestIgniteStore store = new HeartbeatTestIgniteStore(config.ignite, lease.token)) {
            store.prepareAndClear();
            store.write(Collections.singletonList(IgniteHeartbeatStore.Row.copyOf(update(77, 1000000, 5))));
        }
        Path incomplete = directory.resolve("incomplete.txt");
        HeartbeatTestToolTest.writeSample(incomplete, HeartbeatTestToolTest.payload(System.currentTimeMillis() - 100000, 1, 1));
        assertThrows(IllegalArgumentException.class, () -> HeartbeatFileTestJob.main(
                new String[]{"--config", configFile.toString(), "--data", incomplete.toString()}));
        assertEquals(2L, query("SELECT COUNT(*) FROM PUBLIC.HB_STATE_TEST WHERE EID=77").get(0).get(0));
    }

    @Test void importAndUpdaterLocksAreExclusiveAndLostOwnershipStopsWrites() throws Exception {
        try (HeartbeatTestIgniteStore.Lease lease = HeartbeatTestIgniteStore.acquire(config.ignite, "one");
             HeartbeatTestIgniteStore store = new HeartbeatTestIgniteStore(config.ignite, lease.token)) {
            assertThrows(IllegalStateException.class, () -> HeartbeatTestIgniteStore.acquire(config.ignite, "two"));
            store.prepareAndClear();
            HeartbeatTestIgniteStore.releaseStaleLock(config.ignite);
            assertThrows(IllegalStateException.class, store::advanceTime);
            assertThrows(IllegalStateException.class, () -> store.write(
                    Collections.singletonList(IgniteHeartbeatStore.Row.copyOf(update(88, 1000000, 1)))));
        }
        try (HeartbeatTestIgniteStore.Lease ignored = HeartbeatTestIgniteStore.acquire(config.ignite, "next")) { }
    }

    @Test void recoveryKeepsUnknownOwnersAndReclaimsOnlyTheCheckedToken() {
        try (HeartbeatTestIgniteStore.Lease lease = HeartbeatTestIgniteStore.acquire(config.ignite, "legacy");
             org.apache.ignite.client.IgniteClient client = HeartbeatTestIgniteStore.connect(config.ignite)) {
            org.apache.ignite.client.ClientCache<String, String> control = client.cache(HeartbeatTestIgniteStore.CONTROL);
            assertThrows(IllegalStateException.class, () -> HeartbeatTestIgniteStore.recoverLock(config.ignite));
            assertEquals(lease.token, control.get("owner"));
            assertThrows(IllegalStateException.class, () -> HeartbeatTestIgniteStore.recoverLock(config.ignite, owner -> {
                assertEquals(lease.token, owner);
                assertTrue(control.replace("owner", owner, "other:nonce"));
                return true;
            }));
            assertEquals("other:nonce", control.get("owner"));
            assertTrue(HeartbeatTestIgniteStore.recoverLock(config.ignite, "other:nonce"::equals));
            assertFalse(HeartbeatTestIgniteStore.recoverLock(config.ignite, owner -> fail("没有锁时不检查状态")));
        }
    }
}
