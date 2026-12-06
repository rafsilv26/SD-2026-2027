package pt.tpf.arquivocheck;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ArquivoCheckTest {
    @TempDir
    Path temp;

    @Test
    void reportsIntegrityOccupancyAndPlaintextScan() throws Exception {
        Path leader = Files.createDirectory(temp.resolve("leader"));
        Path replica = Files.createDirectory(temp.resolve("dados-r1"));
        Files.createDirectory(leader.resolve("selados"));
        byte[] ciphertext = "encrypted bytes".getBytes(StandardCharsets.UTF_8);
        String chunkId = sha256(ciphertext);
        Files.write(replica.resolve(chunkId + ".bin"), ciphertext);
        Files.writeString(replica.resolve(chunkId + ".hdr"), "1;"
                + Base64.getEncoder().encodeToString(new byte[32]) + ";"
                + Base64.getEncoder().encodeToString(new byte[12]));
        Files.writeString(replica.resolve("quota.txt"), "1000");
        Files.writeString(leader.resolve("registos.log"),
                "1;123;YXV0aG9y;Y2hhbm5lbA==;c2VjcmV0IHRleHQ=\n");
        Files.writeString(leader.resolve("catalogo.txt"),
                chunkId + ";1;1;15;r1;DURAVEL\n");
        Files.writeString(leader.resolve("eventos-lider.txt"), "123;DURAVEL " + chunkId + "\n");

        ByteArrayOutputStream output = new ByteArrayOutputStream();
        int status = ArquivoCheck.run(new String[]{leader.toString(), replica.toString()},
                new PrintStream(output), new PrintStream(new ByteArrayOutputStream()));
        String report = output.toString(StandardCharsets.UTF_8);

        assertEquals(0, status);
        assertTrue(report.contains("Durabilidade"));
        assertTrue(report.contains("DURAVEL: 1"));
        assertTrue(report.contains("r1: 1 chunks locais"));
        assertTrue(report.contains("1000 bytes"));
        assertTrue(report.contains("SHA-256 válido=1"));
        assertTrue(report.contains("Nenhuma correspondência literal encontrada"));
    }

    @Test
    void parsesFailuresAndReportsUnpersistedHistoricalMetrics() throws Exception {
        Path leader = Files.createDirectory(temp.resolve("leader"));
        Path replica = Files.createDirectory(temp.resolve("replica"));
        Path failures = temp.resolve("falhas.txt");
        Files.writeString(failures, "# teste\nr1;1000\nlinha-invalida\n");
        Files.writeString(leader.resolve("catalogo.txt"), "");

        ByteArrayOutputStream output = new ByteArrayOutputStream();
        int status = ArquivoCheck.run(new String[]{leader.toString(), replica.toString(),
                        failures.toString()}, new PrintStream(output),
                new PrintStream(new ByteArrayOutputStream()));
        String report = output.toString(StandardCharsets.UTF_8);

        assertEquals(0, status);
        assertTrue(report.contains("Falhas fornecidas: 1; linhas inválidas ignoradas: 1"));
        assertTrue(report.contains("Durabilidade histórica por instante de falha: não calculável"));
    }

    @Test
    void rejectsMissingReplicaAndDoesNotWriteToInputs() throws Exception {
        Path leader = Files.createDirectory(temp.resolve("leader"));
        ByteArrayOutputStream errors = new ByteArrayOutputStream();
        int status = ArquivoCheck.run(new String[]{leader.toString(), temp.resolve("absent").toString()},
                new PrintStream(new ByteArrayOutputStream()), new PrintStream(errors));
        assertEquals(2, status);
        assertTrue(errors.toString(StandardCharsets.UTF_8).contains("inexistente"));
        try (var files = Files.list(leader)) {
            assertEquals(0, files.count());
        }
    }

    private static String sha256(byte[] input) throws Exception {
        return java.util.HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(input));
    }
}
