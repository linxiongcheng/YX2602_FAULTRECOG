package com.hitachi.yx2602.heartbeat;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

class HeartbeatReaderJobTest {
    @TempDir Path directory;

    @ParameterizedTest
    @ValueSource(strings = {"--check-config", "--check-ignite", "--preview", "--run", "--watch-history-config", "--publish-history-config"})
    void retainsExistingModesWithoutNameOverride(String mode) {
        assertNull(HeartbeatReaderJob.requestedJobName(new String[]{"--config", "local.properties", mode}));
    }

    @ParameterizedTest @ValueSource(strings = {"--run", "--preview"})
    void acceptsOneLiteralNameForExecutionModes(String mode) {
        String name = "夜班 heartbeat $(literal) ${literal}";
        assertEquals(name, HeartbeatReaderJob.requestedJobName(
                new String[]{"--config", "local.properties", mode, "--job-name", name}));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "-bad", " padded", "padded ", "line\nbreak", "line\rbreak"})
    void rejectsInvalidNames(String name) {
        assertThrows(IllegalArgumentException.class, () -> HeartbeatReaderJob.requestedJobName(
                new String[]{"--config", "local.properties", "--run", "--job-name", name}));
    }

    @ParameterizedTest
    @ValueSource(strings = {"--check-config", "--check-ignite", "--watch-history-config", "--publish-history-config"})
    void nameOverrideIsNotSilentlyIgnoredByOtherModes(String mode) {
        assertThrows(IllegalArgumentException.class, () -> HeartbeatReaderJob.requestedJobName(
                new String[]{"--config", "local.properties", mode, "--job-name", "new-name"}));
    }

    @Test void rejectsMissingUnknownAndRepeatedOptionsBeforeReadingConfiguration() {
        for (String[] args : new String[][]{
                {}, {"--config"}, {"--config", "missing", "--run", "--job-name"},
                {"--config", "missing", "--run", "--unknown", "new-name"},
                {"--config", "missing", "--unknown"},
                {"--config", "missing", "--run", "--job-name", "first", "--job-name", "second"}}) {
            assertThrows(IllegalArgumentException.class, () -> HeartbeatReaderJob.main(args));
        }
    }

    @Test void overrideDoesNotRewritePropertiesAndLegacyConfigCheckStillWorks() throws Exception {
        Path file = directory.resolve("local.properties");
        Properties properties = ReaderConfigTest.properties();
        properties.setProperty("job.name", "configured-name");
        try (java.io.Writer writer = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) { properties.store(writer, null); }
        byte[] before = Files.readAllBytes(file);
        String requested = HeartbeatReaderJob.requestedJobName(
                new String[]{"--config", file.toString(), "--run", "--job-name", "temporary-name"});
        assertEquals("temporary-name", requested);
        assertEquals("configured-name", ReaderConfig.load(file).jobName);
        HeartbeatReaderJob.main(new String[]{"--config", file.toString(), "--check-config"});
        assertArrayEquals(before, Files.readAllBytes(file));
    }

    @ParameterizedTest @ValueSource(strings = {"--run", "--preview", "--check-config", "--check-ignite"})
    void acceptsTopicOverrideInReadingAndCheckModes(String mode) {
        HeartbeatReaderJob.LaunchOptions options = HeartbeatReaderJob.launchOptions(
                new String[]{"--config", "local.properties", mode, "--topics", " heartbeat1, heartbeat2 "});
        assertEquals("heartbeat1,heartbeat2", options.topics);
        assertNull(options.jobName);
    }

    @Test void acceptsBothOptionsInEitherOrderAndRejectsRepeatedTopics() {
        for (String[] options : new String[][]{
                {"--topics", "heartbeat3", "--job-name", "reader-three"},
                {"--job-name", "reader-three", "--topics", "heartbeat3"}}) {
            String[] args = {"--config", "local.properties", "--run", options[0], options[1], options[2], options[3]};
            HeartbeatReaderJob.LaunchOptions parsed = HeartbeatReaderJob.launchOptions(args);
            assertEquals("heartbeat3", parsed.topics);
            assertEquals("reader-three", parsed.jobName);
        }
        assertThrows(IllegalArgumentException.class, () -> HeartbeatReaderJob.launchOptions(new String[]{
                "--config", "missing", "--run", "--topics", "heartbeat1", "--topics", "heartbeat2"}));
        for (String mode : new String[]{"--watch-history-config", "--publish-history-config"}) {
            assertThrows(IllegalArgumentException.class, () -> HeartbeatReaderJob.launchOptions(
                    new String[]{"--config", "missing", mode, "--topics", "heartbeat3"}));
        }
    }

    @ParameterizedTest @ValueSource(strings = {"", " ", "heartbeat1,", "heartbeat1,heartbeat1", "bad topic", "--job-name"})
    void rejectsInvalidTopicOverridesBeforeReadingConfig(String topics) {
        assertThrows(IllegalArgumentException.class, () -> HeartbeatReaderJob.main(
                new String[]{"--config", "missing", "--run", "--topics", topics}));
    }

    @Test void overrideWinsBeforeExpansionOrValidationWithoutChangingTheConfigFile() throws Exception {
        Path file = directory.resolve("override.properties");
        Properties properties = ReaderConfigTest.properties();
        properties.setProperty("kafka.input.topic", "${YX2602_UNSET_TOPIC_FOR_OVERRIDE_TEST}");
        try (java.io.Writer writer = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) { properties.store(writer, null); }
        byte[] before = Files.readAllBytes(file);
        ReaderConfig config = ReaderConfig.load(file, "heartbeat1,heartbeat2");
        assertEquals(java.util.Arrays.asList("heartbeat1", "heartbeat2"), config.inputTopics);
        assertEquals(properties.getProperty("kafka.group.id"), config.groupId);
        assertEquals(properties.getProperty("checkpoint.storage"), config.checkpointStorage);
        HeartbeatReaderJob.main(new String[]{"--config", file.toString(), "--check-config", "--topics", "heartbeat3"});
        assertThrows(IllegalArgumentException.class, () -> ReaderConfig.load(file, properties.getProperty("kafka.error.topic")));
        assertArrayEquals(before, Files.readAllBytes(file));
        properties.remove("kafka.input.topic");
        try (java.io.Writer writer = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) { properties.store(writer, null); }
        assertEquals(java.util.Collections.singletonList("heartbeat3"), ReaderConfig.load(file, "heartbeat3").inputTopics);
    }
}
