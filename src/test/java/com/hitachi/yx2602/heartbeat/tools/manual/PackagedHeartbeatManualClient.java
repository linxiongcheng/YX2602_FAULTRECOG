package com.hitachi.yx2602.heartbeat.tools.manual;

import com.hitachi.yx2602.heartbeat.*;

import java.nio.file.Paths;
import java.sql.Timestamp;
import java.util.Arrays;
import java.util.Collections;

/** Child JVM smoke check with only the application JAR and this helper on its classpath. */
public final class PackagedHeartbeatManualClient {
    public static void main(String[] args) throws Exception {
        ReaderConfig config = ReaderConfig.load(Paths.get(args[0]));
        ElevatorUpdate update = new ElevatorUpdate();
        update.elevatorId = 900001; update.createdTimeMs = 1234000; update.historySequence = 1;
        update.sourceTopic = "file-test"; update.state = new ElevatorState(); update.state.floor = 5L;
        try (HeartbeatTestIgniteStore.Lease lease = HeartbeatTestIgniteStore.acquire(config.ignite, "packaged-test");
             HeartbeatTestIgniteStore store = new HeartbeatTestIgniteStore(config.ignite, lease.token)) {
            store.prepareAndClear();
            if (store.write(Collections.singletonList(IgniteHeartbeatStore.Row.copyOf(update))) != 1) throw new AssertionError("write");
            if (store.advanceTime() != 2) throw new AssertionError("advance");
            if (!Arrays.asList(new Timestamp(1264000), 1264000L, "file-test", 5L).equals(store.query(
                    "SELECT CREATEDDATE,CREATED_TIME_MS,SOURCE_TOPIC,FLOOR FROM PUBLIC.HB_STATE_TEST WHERE SLOT=-1").get(0))) {
                throw new AssertionError("test timestamp mapping");
            }
            if (store.write(Collections.singletonList(IgniteHeartbeatStore.Row.copyOf(update))) != 0) throw new AssertionError("older replay");
        }
        System.out.println("PACKAGED_MANUAL_HEARTBEAT_OK");
    }
}
