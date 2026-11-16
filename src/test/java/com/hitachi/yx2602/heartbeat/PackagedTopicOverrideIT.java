package com.hitachi.yx2602.heartbeat;

import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class PackagedTopicOverrideIT {
    @TempDir Path directory;

    @ParameterizedTest @ValueSource(strings = {"heartbeat3", "heartbeat1,heartbeat2"}) @Timeout(25)
    void standaloneEntryValidatesOverriddenTopicsWithoutFlinkLibrariesOrNetwork(String topics) throws Exception {
        Path config = directory.resolve("reader.properties"), log = directory.resolve("check.log");
        Properties properties = ReaderConfigTest.properties();
        properties.setProperty("kafka.input.topic", "old-topic");
        try (java.io.Writer writer = Files.newBufferedWriter(config, StandardCharsets.UTF_8)) { properties.store(writer, null); }
        byte[] before = Files.readAllBytes(config);
        Process process = new ProcessBuilder(Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
                "-Dfile.encoding=UTF-8", "-jar", Paths.get("target/heartbeat-reader-0.1.0.jar").toAbsolutePath().toString(),
                "--config", config.toString(), "--check-config", "--topics", topics)
                .redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertTrue(process.waitFor(15, TimeUnit.SECONDS));
            assertEquals(0, process.exitValue(), Files.readString(log));
            assertTrue(Files.readString(log).contains("本次输入Topic: " + topics));
            assertArrayEquals(before, Files.readAllBytes(config));
        } finally {
            if (process.isAlive()) process.destroyForcibly();
            assertTrue(process.waitFor(5, TimeUnit.SECONDS));
        }
    }
}
