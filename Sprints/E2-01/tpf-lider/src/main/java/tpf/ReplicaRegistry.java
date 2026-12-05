package tpf;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

public final class ReplicaRegistry {
    public enum Estado { VIVA, SUSPEITA, MORTA }
    public record Snapshot(String id, Estado estado, long usados, long quota,
                           long reservados, long ultimoHeartbeat, int chunks) {}
    private static final class Replica {
        String id;
        Estado estado = Estado.MORTA;
        long usados, quota, reservados, ultimoHeartbeat;
        int chunks;
    }

    private final Map<String, Replica> replicas = new HashMap<>();
    private final Consumer<String> logger;

    public ReplicaRegistry(Consumer<String> logger) { this.logger = logger; }

    public synchronized void onHeartbeat(String id, long usados, long quota) {
        if (usados < 0 || quota < 0 || usados > quota) {
            throw new IllegalArgumentException("Heartbeat com ocupação ou quota inválida");
        }
        Replica r = replicas.computeIfAbsent(id, key -> { Replica v = new Replica(); v.id = key; return v; });
        r.usados = Math.max(r.usados, usados);
        r.quota = quota;
        r.ultimoHeartbeat = System.currentTimeMillis();
        mudarEstado(r, Estado.VIVA);
    }

    public synchronized void atualizarEstados(long agora) {
        for (Replica r : replicas.values()) {
            long decorrido = agora - r.ultimoHeartbeat;
            mudarEstado(r, decorrido >= Wire.MORTA_MS ? Estado.MORTA
                    : decorrido >= Wire.SUSPEITA_MS ? Estado.SUSPEITA : Estado.VIVA);
        }
    }

    public synchronized List<String> reserveAndChoose(String chunkId, long tamanho,
                                                       int count, Set<String> exclude) {
        List<Placement.Replica> candidatos = replicas.values().stream()
                .filter(r -> r.estado != Estado.MORTA)
                .map(r -> new Placement.Replica(r.id, r.quota - r.usados - r.reservados))
                .toList();
        List<String> escolhidas = Placement.choose(chunkId, tamanho, count, candidatos, exclude);
        escolhidas.forEach(id -> replicas.get(id).reservados += tamanho);
        return escolhidas;
    }

    public synchronized void confirmarReserva(String id, long tamanho) {
        Replica r = replicas.get(id);
        if (r != null) {
            r.reservados = Math.max(0, r.reservados - tamanho);
            r.usados += tamanho;
        }
    }
    public synchronized void libertar(String id, long tamanho) {
        Replica r = replicas.get(id);
        if (r != null) r.reservados = Math.max(0, r.reservados - tamanho);
    }
    public synchronized void inventario(String id, int chunks) {
        Replica r = replicas.get(id);
        if (r != null) r.chunks = chunks;
    }
    public synchronized void remover(String id) { replicas.remove(id); }
    public synchronized List<Snapshot> snapshots() {
        return replicas.values().stream().map(r -> new Snapshot(r.id, r.estado, r.usados,
                r.quota, r.reservados, r.ultimoHeartbeat, r.chunks)).toList();
    }

    private void mudarEstado(Replica r, Estado novo) {
        if (r.estado != novo) {
            Estado anterior = r.estado;
            r.estado = novo;
            logger.accept("ESTADO " + r.id + " " + anterior + " -> " + novo);
        }
    }
}
