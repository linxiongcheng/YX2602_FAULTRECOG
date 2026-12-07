package com.hitachi.yx2602.heartbeat;

import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Base64;
import java.util.function.ObjIntConsumer;

/** Keeps original Kafka values separate from the information required to replay a sample. */
final class HeartbeatSampleFile {
    private static final String HEADER = "heartbeat-sample-v1\tbytes\ttopic\tpartition\toffset\ttimestamp\tports\tkey_base64";

    private HeartbeatSampleFile() { }

    static Path indexPath(Path data) { return data.resolveSibling(data.getFileName() + ".index"); }

    static String sourceId(String topic, int partition, long offset) { return topic + ":" + partition + ":" + offset; }

    static int portBit(int port) { return 1 << (port - 1); }

    static void writeHeader(BufferedWriter index) throws IOException {
        index.write(HEADER);
        index.newLine();
    }

    static void writeEntry(BufferedWriter index, RawHeartbeat raw, int ports) throws IOException {
        String key = raw.key == null ? "-" : Base64.getEncoder().encodeToString(raw.key);
        index.write(raw.value.length + "\t" + raw.topic + "\t" + raw.partition + "\t" + raw.offset
                + "\t" + raw.kafkaTimestampMs + "\t" + ports + "\t" + key);
        index.newLine();
    }

    static String scan(Path data, ObjIntConsumer<RawHeartbeat> action) throws IOException {
        Path index = indexPath(data);
        if (!Files.isRegularFile(index)) {
            throw new IOException("缺少采样索引 " + index + "，请用新版 sample 命令重新生成数据");
        }
        MessageDigest dataHash = sha256(), indexHash = sha256();
        long remaining = Files.size(data);
        try (DigestInputStream dataInput = new DigestInputStream(
                    new BufferedInputStream(Files.newInputStream(data)), dataHash);
             DigestInputStream indexInput = new DigestInputStream(Files.newInputStream(index), indexHash);
             BufferedReader reader = new BufferedReader(new InputStreamReader(indexInput, StandardCharsets.UTF_8.newDecoder()))) {
            if (!HEADER.equals(reader.readLine())) throw new IOException("采样索引格式不正确: " + index);
            String line;
            int row = 0;
            while ((line = reader.readLine()) != null) {
                row++;
                String[] parts = line.split("\t", -1);
                try {
                    if (parts.length != 7 || !parts[1].matches("[A-Za-z0-9._-]+")) {
                        throw new IllegalArgumentException("索引列不完整");
                    }
                    int length = Integer.parseInt(parts[0]);
                    int partition = Integer.parseInt(parts[2]);
                    long offset = Long.parseLong(parts[3]);
                    long timestamp = Long.parseLong(parts[4]);
                    int ports = Integer.parseInt(parts[5]);
                    byte[] key = parts[6].equals("-") ? null : Base64.getDecoder().decode(parts[6]);
                    if (length <= 0 || length >= remaining || partition < 0 || offset < 0 || ports < 1 || ports > 7) {
                        throw new IllegalArgumentException("字节长度、来源或端口不合法");
                    }
                    byte[] value = dataInput.readNBytes(length);
                    if (value.length != length || dataInput.read() != '\n') {
                        throw new IOException("数据与索引不匹配，消息序号=" + row);
                    }
                    remaining -= (long) length + 1;
                    action.accept(new RawHeartbeat(value, key, parts[1], partition, offset, timestamp), ports);
                } catch (IllegalArgumentException e) {
                    throw new IllegalArgumentException("测试样本第 " + row + " 条消息: " + e.getMessage(), e);
                }
            }
            if (remaining != 0 || dataInput.read() != -1) throw new IOException("数据文件还有未被索引的字节: " + data);
        }
        return Base64.getEncoder().encodeToString(dataHash.digest()) + ":"
                + Base64.getEncoder().encodeToString(indexHash.digest());
    }

    private static MessageDigest sha256() {
        try { return MessageDigest.getInstance("SHA-256"); }
        catch (NoSuchAlgorithmException failure) { throw new IllegalStateException("SHA-256不可用", failure); }
    }
}
