package tpf;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

public final class ReplicatedWriter implements AutoCloseable {
    private static final class Transfer {
        final ChunkSelado chunk;
        final Set<String> tried = new HashSet<>();
        final Set<String> confirmed = new HashSet<>();
        final Map<String, Integer> pending = new HashMap<>();
        int rounds;
        boolean durableLogged;
        Transfer(ChunkSelado chunk) { this.chunk = chunk; }
    }

    private final ReplicaRegistry registry;
    private final Catalog catalog;
    private final Consumer<String> publish;
    private final Consumer<String> logger;
    private final ScheduledExecutorService timers = Executors.newScheduledThreadPool(2);
    private final Map<String, Transfer> transfers = new HashMap<>();

    public ReplicatedWriter(ReplicaRegistry registry, Catalog catalog,
                            Consumer<String> publish, Consumer<String> logger) {
        this.registry = registry;
        this.catalog = catalog;
        this.publish = publish;
        this.logger = logger;
    }

    public void selado(ChunkSelado chunk) {
        Transfer t = new Transfer(chunk);
        synchronized (transfers) {
            if (transfers.putIfAbsent(chunk.chunkId(), t) != null) return;
        }

        try {
            catalog.adicionar(new EntradaCatalogo(chunk.chunkId(), chunk.lsnDe(),
                    chunk.lsnAte(), chunk.tamanho(), java.util.List.of(), "SELADO"));
            iniciarRonda(t);
        } catch (Exception e) {
            logger.accept("ERRO catálogo " + e.getMessage());
        }
    }

    public void enviarReparacao(ChunkSelado chunk, String replicaId) {
        Transfer transfer;
        synchronized (transfers) {
            transfer = transfers.computeIfAbsent(chunk.chunkId(), ignored -> new Transfer(chunk));
        }
        synchronized (transfer) {
            transfer.confirmed.addAll(catalog.copias(chunk.chunkId()));
            if (transfer.confirmed.contains(replicaId) || transfer.pending.containsKey(replicaId)) {
                registry.libertar(replicaId, chunk.tamanho());
                return;
            }
            transfer.tried.add(replicaId);
            transfer.pending.put(replicaId, transfer.rounds + 1);
        }
        try {
            String message = "STORE;" + chunk.chunkId() + ";"
                    + Base64.getEncoder().encodeToString(
                    chunk.header().getBytes(StandardCharsets.UTF_8))
                    + ";" + Base64.getEncoder().encodeToString(chunk.ciphertext());
            logger.accept("STORE " + chunk.chunkId() + " -> " + replicaId);
            publish.accept("tpf-r-" + replicaId + ";" + message);
        } catch (RuntimeException e) {
            synchronized (transfer) { transfer.pending.remove(replicaId); }
            registry.libertar(replicaId, chunk.tamanho());
            logger.accept("ERRO STORE reparação " + chunk.chunkId() + " -> "
                    + replicaId + ": " + e.getMessage());
            return;
        }
        timers.schedule(() -> {
            synchronized (transfer) {
                if (transfer.pending.remove(replicaId) != null) {
                    registry.libertar(replicaId, chunk.tamanho());
                    logger.accept("ACK_TIMEOUT " + chunk.chunkId() + " " + replicaId);
                }
            }
        }, Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    public int reparacoesEnCurso() {
        synchronized (transfers) {
            return transfers.values().stream().mapToInt(t -> {
                synchronized (t) { return t.pending.size(); }
            }).sum();
        }
    }

    public Set<String> replicasPendentes(String chunkId) {
        synchronized (transfers) {
            Transfer transfer = transfers.get(chunkId);
            if (transfer == null) return Set.of();
            synchronized (transfer) { return Set.copyOf(transfer.pending.keySet()); }
        }
    }

    public void confirmarInventario(String chunkId, String replicaId, long tamanho) {
        synchronized (transfers) {
            Transfer transfer = transfers.get(chunkId);
            if (transfer == null) return;
            synchronized (transfer) {
                if (transfer.pending.remove(replicaId) != null)
                    registry.libertar(replicaId, tamanho);
                transfer.confirmed.add(replicaId);
            }
        }
    }

    private void iniciarRonda(Transfer t) {
        synchronized (t) {
            if (t.confirmed.size() >= Wire.R || t.rounds >= Wire.MAX_RONDAS) {
                if (t.confirmed.size() < Wire.R)
                    logger.accept("SUBREPLICADO " + t.chunk.chunkId() + " "
                            + t.confirmed.size() + "/" + Wire.R);
                return;
            }
            t.rounds++;
            logger.accept("RONDA " + t.chunk.chunkId() + " " + t.rounds);
            int needed = Wire.R - t.confirmed.size();
            var chosen = registry.reserveAndChoose(t.chunk.chunkId(), t.chunk.tamanho(),
                    needed, t.tried);
            if (t.rounds == 1 && chosen.size() < Wire.R)
                logger.accept("SUBREPLICADO " + t.chunk.chunkId() + " " + chosen.size() + "/" + Wire.R);
            for (String id : chosen) {
                t.tried.add(id);
                t.pending.put(id, t.rounds);
                logger.accept("STORE " + t.chunk.chunkId() + " -> " + id);
                String message = "STORE;" + t.chunk.chunkId() + ";"
                        + Base64.getEncoder().encodeToString(t.chunk.header().getBytes(StandardCharsets.UTF_8))
                        + ";" + Base64.getEncoder().encodeToString(t.chunk.ciphertext());
                try {
                    publish.accept("tpf-r-" + id + ";" + message);
                } catch (RuntimeException e) {
                    t.pending.remove(id);
                    registry.libertar(id, t.chunk.tamanho());
                    logger.accept("ERRO STORE " + t.chunk.chunkId() + " -> " + id + ": " + e.getMessage());
                }
            }
            int round = t.rounds;
            timers.schedule(() -> expirar(t, round), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        }
    }

    public void mensagemReplica(String authenticatedId, String message) {
        String[] p = message.split(";", -1);
        try {
            if ((p.length == 4 || p.length == 5) && p[0].equals("HB")
                    && p[1].equals(authenticatedId)) {
                registry.onHeartbeat(authenticatedId, Long.parseLong(p[2]), Long.parseLong(p[3]));
            } else if (p.length >= 3 && p[0].equals("INVENTARIO") && p[1].equals(authenticatedId)) {
                int count;
                if (p.length >= 5) count = Integer.parseInt(p[3]);
                else count = p.length == 3 || p[2].isEmpty() ? 0 : p[2].split(",").length;
                registry.inventario(authenticatedId, count);
            } else if (p.length == 4 && p[0].equals("ACK")) {
                aceitarAck(authenticatedId, p[1], p[2], p[3]);
            } else if (p[0].equals("DATA") || p[0].equals("MANIFESTO")
                    || p[0].equals("POSSE")) {
                return;
            } else {
                logger.accept("ERRO mensagem de réplica inválida " + authenticatedId);
            }
        } catch (Exception e) {
            logger.accept("ERRO mensagem de réplica " + e.getMessage());
        }
    }

    private void aceitarAck(String authenticatedId, String idDeclarado,
                            String chunkId, String hash) throws Exception {
        Transfer t;
        synchronized (transfers) { t = transfers.get(chunkId); }
        String motivo = null;
        if (!authenticatedId.equals(idDeclarado)) motivo = "id não corresponde à ligação";
        else if (!chunkId.equals(hash)) motivo = "hash incorreto";
        else if (t == null) motivo = "chunk desconhecido";
        else synchronized (t) {
            if (!t.pending.containsKey(authenticatedId)) motivo = "STORE não enviado";
            else {
                if (!catalog.confirmar(chunkId, authenticatedId, Wire.R))
                    motivo = "chunk ausente do catálogo";
                else {
                    t.pending.remove(authenticatedId);
                    t.confirmed.add(authenticatedId);
                    registry.confirmarReserva(authenticatedId, t.chunk.tamanho());
                    logger.accept("ACK " + chunkId + " " + authenticatedId);
                    if (!t.durableLogged && t.confirmed.size() >= Wire.ackNecessarios()) {
                        t.durableLogged = true;
                        logger.accept("DURAVEL " + chunkId);
                    }
                    return;
                }
            }
        }
        logger.accept("ACK-REJEITADO " + chunkId + " " + authenticatedId + " " + motivo);
    }

    private void expirar(Transfer t, int round) {
        synchronized (t) {
            if (t.rounds != round) return;
            List<String> expired = t.pending.entrySet().stream()
                    .filter(entry -> entry.getValue() == round)
                    .map(Map.Entry::getKey).toList();
            for (String id : expired) {
                t.pending.remove(id);
                registry.libertar(id, t.chunk.tamanho());
            }
        }
        iniciarRonda(t);
    }

    @Override public void close() { timers.shutdownNow(); }
}
