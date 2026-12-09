package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import javax.crypto.AEADBadTagException;

public final class Recovery {
    public record Resultado(List<Registo> registos, List<String> replicas, List<String> falhas,
                            List<String> lsnEmFalta) {
        public Resultado {
            registos = List.copyOf(registos);
            replicas = List.copyOf(replicas);
            falhas = List.copyOf(falhas);
            lsnEmFalta = List.copyOf(lsnEmFalta);
        }
    }

    private final Path base;
    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final ReplicaProtocol protocol;
    private final Reconciler reconciler;
    private final byte[] masterKey;
    private final Consumer<String> logger;

    public Recovery(Path base, Catalog catalog, ReplicaRegistry registry, ReplicaProtocol protocol,
                    Reconciler reconciler, byte[] masterKey, Consumer<String> logger) {
        this.base = base;
        this.catalog = catalog;
        this.registry = registry;
        this.protocol = protocol;
        this.reconciler = reconciler;
        this.masterKey = masterKey.clone();
        this.logger = logger;
    }

    public List<Registo> recuperar(long lsnDe, long lsnAte) throws Exception {
        if (lsnDe < 1 || lsnAte < lsnDe) throw new IllegalArgumentException("Intervalo LSN inválido");
        return recuperarComDetalhes(lsnDe, lsnAte).registos();
    }

    public Resultado recuperarComDetalhes(long lsnDe, long lsnAte) throws Exception {
        List<Registo> recovered = new ArrayList<>();
        List<String> sources = new ArrayList<>();
        List<String> failures = new ArrayList<>();
        List<EntradaCatalogo> chunks = catalog.chunksEntre(lsnDe, lsnAte);
        for (EntradaCatalogo entry : chunks) {
            boolean found = false;
            List<String> candidates = registry.ordenarPorHeartbeatMaisRecente(
                    catalog.copiasNaoMortas(entry.chunkId(), registry));
            for (String replica : candidates) {
                try {
                    Wire.Data data = protocol.pedirChunk(replica, entry.chunkId(), Wire.ACK_TIMEOUT_MS);
                    List<Registo> records = decode(entry.chunkId(), data);
                    recovered.addAll(records.stream().filter(r -> r.lsn() >= lsnDe
                            && r.lsn() <= lsnAte).toList());
                    sources.add(entry.chunkId() + "=" + replica);
                    found = true;
                    break;
                } catch (Exception e) {
                    String message = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
                    failures.add(entry.chunkId() + "=" + replica + ":" + message);
                }
            }
            if (!found) {
                logger.accept("ERRO recuperação chunk " + entry.chunkId() + " LSN "
                        + entry.lsnDe() + "-" + entry.lsnAte());
            }
        }
        recovered.sort(Comparator.comparingLong(Registo::lsn));
        List<String> missing = new ArrayList<>();
        long cursor = lsnDe;
        boolean endCovered = false;
        for (Registo record : recovered) {
            if (record.lsn() > cursor) missing.add(intervalo(cursor, record.lsn() - 1));
            if (record.lsn() >= cursor) {
                if (record.lsn() == Long.MAX_VALUE) endCovered = true;
                else cursor = record.lsn() + 1;
            }
        }
        if (!endCovered && cursor <= lsnAte) missing.add(intervalo(cursor, lsnAte));
        if (!missing.isEmpty()) logger.accept("LSN_EM_FALTA " + String.join(",", missing));
        return new Resultado(recovered, sources, failures, missing);
    }

    private static String intervalo(long inicio, long fim) {
        return inicio == fim ? Long.toString(inicio) : inicio + "-" + fim;
    }

    List<Registo> decode(String chunkId, Wire.Data data) throws Exception {
        if (!chunkId.equals(data.chunkId())
                || !ChunkCrypto.sha256Hex(data.dados()).equals(chunkId)) {
            logger.accept("INTEGRIDADE;" + chunkId + ";" + data.replica());
            throw new IntegridadeException("hash do chunk incorreto");
        }
        Sealed sealed = new Sealed(data.dados(), chunkId, data.salt(), data.nonce(),
                data.versaoChave());
        byte[] plaintext;
        try {
            plaintext = ChunkCrypto.open(sealed, masterKey);
        } catch (AEADBadTagException | IllegalArgumentException e) {
            logger.accept("INTEGRIDADE;" + chunkId + ";" + data.replica());
            throw new IntegridadeException("autenticação do chunk falhou", e);
        }
        return Chunk.ler(plaintext);
    }

    public List<Registo> recuperarTudo() throws Exception {
        protocol.limparManifestos();
        protocol.publish("tpf-ctl", "MANIFESTO?;" + protocol.novoPedido());
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Wire.ESPERA_MANIFESTO_MS);
        Catalog recoveredCatalog = null;
        long highestVersion = -1;
        while (System.nanoTime() < deadline) {
            long remainingMs = Math.max(1,
                    TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()));
            Map.Entry<String, Wire.Manifesto> response = protocol.esperarManifesto(remainingMs);
            if (response == null) break;
            Wire.Manifesto manifest = response.getValue();
            try {
                if (!ChunkCrypto.sha256Hex(manifest.dados()).equals(manifest.chunkId())) {
                    logger.accept("MANIFESTO_INVALIDO " + response.getKey() + " hash");
                    continue;
                }
                Sealed sealed = new Sealed(manifest.dados(), manifest.chunkId(), manifest.salt(),
                        manifest.nonce(), manifest.versaoChave());
                byte[] plaintext = ChunkCrypto.open(sealed, masterKey);
                if (!aceitarVersaoManifesto(highestVersion, manifest.versao())) continue;
                Catalog candidate = new Catalog(base.resolve("catalogo-recuperado.tmp"));
                candidate.deManifesto(plaintext);
                recoveredCatalog = candidate;
                highestVersion = manifest.versao();
                if (FalhasTeste.ativa(5)) break;
            } catch (Exception e) {
                logger.accept("MANIFESTO_INVALIDO " + response.getKey() + " " + e.getMessage());
            }
        }
        if (recoveredCatalog == null) throw new IOException("Nenhum manifesto válido recebido");
        catalog.substituirTudo(recoveredCatalog.entradas());
        Files.deleteIfExists(base.resolve("catalogo-recuperado.tmp"));
        reconciler.adotarVersaoManifesto(highestVersion);

        List<CompletableFuture<Wire.Inventario>> requests = new ArrayList<>();
        for (String replica : registry.snapshots().stream().map(ReplicaRegistry.Snapshot::id).toList()) {
            String pedido = protocol.novoPedido();
            requests.add(protocol.pedirInventario(replica, pedido));
        }
        for (CompletableFuture<Wire.Inventario> request : requests) {
            try {
                Wire.Inventario inventory = request.get(Wire.ESPERA_MANIFESTO_MS,
                        TimeUnit.MILLISECONDS);
                reconciler.onInventario(inventory.replica(), inventory.chunkIds());
            } catch (Exception e) {
                logger.accept("ERRO INVENTARIO recuperação: " + e.getMessage());
            }
        }

        List<EntradaCatalogo> entries = catalog.entradas();
        if (entries.isEmpty()) {
            writeRecords(List.of());
            logger.accept("RECUPERADO;0;0;0");
            return List.of();
        }
        long from = entries.stream().mapToLong(EntradaCatalogo::lsnDe).min().orElse(1);
        long to = entries.stream().mapToLong(EntradaCatalogo::lsnAte).max().orElse(0);
        Resultado result = recuperarComDetalhes(from, to);
        guardarRecuperacaoTotal(from, to, result);
        return result.registos();
    }

    static boolean aceitarVersaoManifesto(long atual, long recebida) {
        return recebida > atual && (atual < 0 || !FalhasTeste.ativa(5));
    }

    void guardarRecuperacaoTotal(long from, long to, Resultado result) throws IOException {
        List<String> chunksRecovered = result.replicas().stream()
                .map(source -> source.substring(0, source.indexOf('='))).distinct().toList();
        List<EntradaCatalogo> retained = catalog.entradas().stream()
                .filter(entry -> chunksRecovered.contains(entry.chunkId())).toList();
        List<String> lostChunks = catalog.entradas().stream()
                .filter(entry -> !chunksRecovered.contains(entry.chunkId()))
                .map(entry -> entry.chunkId() + ";" + entry.lsnDe() + ";" + entry.lsnAte())
                .toList();
        if (!lostChunks.isEmpty()) {
            catalog.substituirTudo(retained);
            lostChunks.forEach(chunk -> logger.accept("PERDA_RECUPERACAO;" + chunk));
        }
        writeRecords(result.registos());
        if (!result.lsnEmFalta().isEmpty())
            logger.accept("LSN_EM_FALTA " + String.join(",", result.lsnEmFalta()));
        logger.accept("RECUPERADO;" + from + ";" + to + ";" + result.registos().size());
    }

    private static final class IntegridadeException extends IOException {
        IntegridadeException(String message) { super(message); }
        IntegridadeException(String message, Throwable cause) { super(message, cause); }
    }

    private void writeRecords(List<Registo> records) throws IOException {
        Path log = base.resolve("registos.log");
        Path parent = log.toAbsolutePath().getParent();
        Files.createDirectories(parent);
        Path temp = Files.createTempFile(parent, "registos-", ".tmp");
        try {
            StringBuilder contents = new StringBuilder();
            for (Registo record : records.stream().sorted(Comparator.comparingLong(Registo::lsn)).toList()) {
                contents.append(record.lsn()).append(';').append(record.instante()).append(';')
                        .append(b64(record.autor())).append(';').append(b64(record.canal())).append(';')
                        .append(b64(record.texto())).append('\n');
            }
            try (FileChannel channel = FileChannel.open(temp, StandardOpenOption.WRITE)) {
                ByteBuffer buffer = StandardCharsets.UTF_8.encode(contents.toString());
                while (buffer.hasRemaining()) channel.write(buffer);
                channel.force(true);
            }
            Files.move(temp, log, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    private static String b64(String text) {
        return Base64.getEncoder().encodeToString(text.getBytes(StandardCharsets.UTF_8));
    }
}
