package tpf;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

public final class Placement {
    public record Replica(String id, long livre) {}

    private Placement() {}

    public static List<String> choose(String chunkId, long tamanho, int count,
                                      List<Replica> vivas, Set<String> exclude) {
        List<Scored> candidates = new ArrayList<>();
        if (tamanho < 0 || count <= 0) return List.of();
        for (Replica replica : vivas) {
            if (exclude.contains(replica.id()) || replica.livre() < tamanho
                    || replica.livre() - tamanho < Wire.MARGEM_BYTES) continue;
            double u = uniform(chunkId + "|" + replica.id());
            double score = Math.pow(replica.livre(), Wire.ALFA) / -Math.log(u);
            candidates.add(new Scored(replica.id(), score));
        }
        candidates.sort(Comparator.comparingDouble(Scored::score).reversed()
                .thenComparing(Scored::id));
        return candidates.stream().limit(Math.max(0, count)).map(Scored::id).toList();
    }

    private static double uniform(String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8));
            long first = ByteBuffer.wrap(digest).getLong() >>> 11;
            return (first + 0.5) / 0x1.0p53;
        } catch (Exception e) {
            throw new IllegalStateException("SHA-256 indisponível", e);
        }
    }

    private record Scored(String id, double score) {}
}
