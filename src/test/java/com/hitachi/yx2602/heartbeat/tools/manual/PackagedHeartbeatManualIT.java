package com.hitachi.yx2602.heartbeat.tools.manual;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class PackagedHeartbeatManualIT {
    @TempDir Path directory;

    @Test @Timeout(45) void packagedTestStoreAndTimeUpdaterDoNotNeedServerSideApplicationClasses() throws Exception {
        HeartbeatManualTestIntegrationTest.directory = directory;
        HeartbeatManualTestIntegrationTest.start();
        try {
            Path output = directory.resolve("child.log");
            Process process = new ProcessBuilder(Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
                    "-Dfile.encoding=UTF-8", "--add-opens=java.base/java.nio=ALL-UNNAMED",
                    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED", "--add-opens=java.base/java.lang=ALL-UNNAMED",
                    "--add-opens=java.base/java.util=ALL-UNNAMED", "--add-opens=java.base/java.io=ALL-UNNAMED",
                    "-cp", Paths.get("target/heartbeat-reader-0.1.0.jar").toAbsolutePath()
                            + File.pathSeparator + Paths.get("target/test-classes").toAbsolutePath(),
                    PackagedHeartbeatManualClient.class.getName(), directory.resolve("local.properties").toString())
                    .redirectErrorStream(true).redirectOutput(output.toFile()).start();
            try {
                assertTrue(process.waitFor(25, TimeUnit.SECONDS));
                assertEquals(0, process.exitValue(), Files.readString(output));
                assertTrue(Files.readString(output).contains("PACKAGED_MANUAL_HEARTBEAT_OK"));
            } finally {
                if (process.isAlive()) process.destroyForcibly();
                assertTrue(process.waitFor(5, TimeUnit.SECONDS));
            }
            new HeartbeatManualTestIntegrationTest().unchangedProduction();
        } finally { HeartbeatManualTestIntegrationTest.stop(); }
    }
}
