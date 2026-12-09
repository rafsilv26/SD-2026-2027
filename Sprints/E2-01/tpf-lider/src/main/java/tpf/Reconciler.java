package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

public final class Reconciler implements AutoCloseable {
    private record Desafio(String chunkId, long inicio, int comprimento, byte[] nonce,
                           String esperado) {
        String linha() {
            return chunkId + ";" + inicio + ";" + comprimento + ";" + Wire.b64(nonce)
                    + ";" + esperado;
        }
    }

    private final Path base;
    private final Path selados;
    private final Path desafiosFile;
    private final Path desafiosUsadosFile;
    private final Path versaoFile;
    private final ReplicaRegistry registry;
    private final Catalog catalog;
    private final ReplicatedWriter writer;
    private final ReplicaProtocol protocol;
    private final byte[] masterKey;
    private final Consumer<String> logger;
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private final SecureRandom random = new SecureRandom();
    private final Set<String> usedChallenges = new HashSet<>();
    private long manifestVersion;
    private byte[] lastManifestHash;
    private long lastManifestAt;
    private boolean running;

    public Reconciler(Path base, ReplicaRegistry registry, Catalog catalog, ReplicatedWriter writer,
                      ReplicaProtocol protocol, byte[] masterKey, Consumer<String> logger)
            throws IOException {
        this.base = base;
        this.selados = base.resolve("selados");
        this.desafiosFile = base.resolve("desafios.txt");
        this.desafiosUsadosFile = base.resolve("desafios-usados.txt");
        this.versaoFile = base.resolve("manifesto.version");
        this.registry = registry;
        this.catalog = catalog;
        this.writer = writer;
        this.protocol = protocol;
        this.masterKey = masterKey.clone();
        this.logger = logger;
        if (Files.exists(versaoFile)) manifestVersion = Long.parseLong(Files.readString(versaoFile).trim());
        if (Files.exists(desafiosUsadosFile)) {
            usedChallenges.addAll(Files.readAllLines(desafiosUsadosFile, StandardCharsets.UTF_8));
        }
    }

    public synchronized void start() {
        if (running) return;
        running = true;
        timer.scheduleWithFixedDelay(this::safeRonda, 0, Wire.RECONCILIACAO_MS,
                TimeUnit.MILLISECONDS);
    }

    public void ronda() throws Exception {
        repararSubreplicados();
        removerExcesso();
        desafiarPosse();
        publicarManifesto(false);
    }

    private void safeRonda() {
        try { ronda(); }
        catch (Exception e) { logger.accept("ERRO RECONCILIADOR " + e.getMessage()); }
    }

    public void repararSubreplicados() throws Exception {
        List<EntradaCatalogo> ordered = new ArrayList<>(catalog.entradas());
        ordered.sort(Comparator.comparingInt(e -> copiasContabilizadas(e).size()));
        int repairedChunks = 0;
        for (EntradaCatalogo entry : ordered) {
            if (repairedChunks >= Wire.REPARACOES_POR_RONDA) break;
            List<String> copies = copiasContabilizadas(entry);
            Set<String> excluded = new HashSet<>(entry.replicas());
            Set<String> pending = writer.replicasPendentes(entry.chunkId());
            excluded.addAll(pending);
            int needed = Wire.R - copies.size() - pending.size();
            if (needed <= 0) continue;
            logger.accept("SUBREPLICADO " + entry.chunkId() + " " + copies.size() + "/" + Wire.R);
            List<String> targets = registry.reserveAndChoose(entry.chunkId(), entry.tamanho(),
                    needed, Set.copyOf(excluded));
            if (targets.isEmpty()) continue;
            ChunkSelado chunk;
            try { chunk = obterChunk(entry, copies); }
            catch (Exception e) {
                for (String target : targets) registry.libertar(target, entry.tamanho());
                logger.accept("ERRO reparação sem origem " + entry.chunkId() + ": " + e.getMessage());
                continue;
            }
            for (String target : targets) {
                writer.enviarReparacao(chunk, target);
                logger.accept("REPARACAO;" + entry.chunkId() + ";" + origem(entry, copies)
                        + ";" + target);
            }
            repairedChunks++;
        }
    }

    private List<String> copiasContabilizadas(EntradaCatalogo entry) {
        return FalhasTeste.copiasContabilizadas(
                catalog.copiasNaoMortas(entry.chunkId(), registry), registry);
    }

    private ChunkSelado obterChunk(EntradaCatalogo entry, List<String> copies) throws Exception {
        Path bin = selados.resolve(entry.chunkId() + ".bin");
        Path hdr = selados.resolve(entry.chunkId() + ".hdr");
        if (Files.isRegularFile(bin) && Files.isRegularFile(hdr)) {
            byte[] bytes = Files.readAllBytes(bin);
            if (!ChunkCrypto.sha256Hex(bytes).equals(entry.chunkId()))
                throw new IOException("hash local inválido");
            return new ChunkSelado(entry.chunkId(), entry.lsnDe(), entry.lsnAte(), bytes,
                    Files.readString(hdr, StandardCharsets.UTF_8));
        }
        for (String source : registry.ordenarPorHeartbeatMaisRecente(copies)) {
            try {
                Wire.Data response = protocol.pedirChunk(source, entry.chunkId(), Wire.ACK_TIMEOUT_MS);
                if (!response.chunkId().equals(entry.chunkId())
                        || !ChunkCrypto.sha256Hex(response.dados()).equals(entry.chunkId())) {
                    logger.accept("INTEGRIDADE;" + entry.chunkId() + ";" + source);
                    continue;
                }
                String header = response.versaoChave() + ";" + Wire.b64(response.salt()) + ";"
                        + Wire.b64(response.nonce());
                return new ChunkSelado(entry.chunkId(), entry.lsnDe(), entry.lsnAte(),
                        response.dados(), header);
            } catch (Exception e) {
                logger.accept("ERRO FETCH reparação " + entry.chunkId() + " " + source
                        + ": " + e.getMessage());
            }
        }
        throw new IOException("nenhuma cópia de origem disponível");
    }

    private String origem(EntradaCatalogo entry, List<String> copies) {
        Path bin = selados.resolve(entry.chunkId() + ".bin");
        return Files.isRegularFile(bin) ? "selados"
                : copies.isEmpty() ? "indisponivel" : copies.get(0);
    }

    public void removerExcesso() {
        for (EntradaCatalogo entry : catalog.entradas()) {
            List<String> copies = entry.replicas();
            if (copies.size() <= Wire.R) continue;
            logger.accept("EXCESSO " + entry.chunkId() + " " + copies.size() + "/" + Wire.R);
            var snapshots = registry.snapshots().stream().collect(
                    java.util.stream.Collectors.toMap(ReplicaRegistry.Snapshot::id, r -> r));
            List<String> remove = copies.stream().sorted(Comparator.comparingLong(id -> {
                ReplicaRegistry.Snapshot snapshot = snapshots.get(id);
                return snapshot == null ? Long.MIN_VALUE : snapshot.quota() - snapshot.usados();
            })).limit(copies.size() - Wire.R).toList();
            for (String replica : remove) {
                try {
                    protocol.publish("tpf-r-" + replica, "DELETE;" + entry.chunkId());
                    registry.reduzirUsados(replica, entry.tamanho());
                    if (catalog.removerReplica(entry.chunkId(), replica))
                        logger.accept("REMOVIDO " + entry.chunkId() + " " + replica);
                } catch (Exception e) {
                    logger.accept("ERRO DELETE " + entry.chunkId() + " " + replica + ": "
                            + e.getMessage());
                }
            }
        }
    }

    public void desafiarPosse() throws Exception {
        List<EntradaCatalogo> entries = catalog.entradas().stream()
                .filter(e -> !e.replicas().isEmpty()).toList();
        if (entries.isEmpty()) return;
        List<Desafio> all = new ArrayList<>();
        for (EntradaCatalogo entry : entries) {
            try { all.addAll(desafios(entry)); }
            catch (IOException e) {
                logger.accept("ERRO desafio " + entry.chunkId() + ": " + e.getMessage());
            }
        }
        List<Desafio> available = all.stream()
                .filter(d -> !usedChallenges.contains(d.chunkId() + ";" + Wire.b64(d.nonce())))
                .toList();
        if (available.isEmpty()) return;
        Desafio challenge = available.get(random.nextInt(available.size()));
        EntradaCatalogo entry = catalog.obter(challenge.chunkId());
        List<String> replicas = entry.replicas().stream()
                .filter(id -> registry.estado(id) != ReplicaRegistry.Estado.MORTA).toList();
        if (replicas.isEmpty()) return;
        String replica = replicas.get(random.nextInt(replicas.size()));
        String request = protocol.novoPedido();
        CompletableFuture<String> answer = protocol.esperarPosse(replica, request,
                challenge.chunkId(), challenge.inicio(), challenge.comprimento(), challenge.nonce());
        usedChallenges.add(challenge.chunkId() + ";" + Wire.b64(challenge.nonce()));
        atomicWrite(desafiosUsadosFile, String.join("\n", usedChallenges) + "\n");
        try {
            String actual = answer.get(Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            if (!MessageDigest.isEqual(actual.getBytes(StandardCharsets.US_ASCII),
                    challenge.esperado().getBytes(StandardCharsets.US_ASCII))) {
                throw new IOException("resposta de posse incorreta");
            }
        } catch (Exception e) {
            protocol.publish("tpf-r-" + replica, "DELETE;" + challenge.chunkId());
            EntradaCatalogo failed = catalog.obter(challenge.chunkId());
            if (failed != null) registry.reduzirUsados(replica, failed.tamanho());
            catalog.removerReplica(challenge.chunkId(), replica);
            manifestChanged();
            logger.accept("POSSE_FALHOU " + challenge.chunkId() + " " + replica);
        } finally {
            answer.cancel(true);
        }
    }

    private synchronized List<Desafio> desafios(EntradaCatalogo entry) throws Exception {
        return desafios(entry, null);
    }

    public void precalcularDesafios(ChunkSelado chunk) {
        EntradaCatalogo entry = catalog.obter(chunk.chunkId());
        if (entry == null) {
            entry = new EntradaCatalogo(chunk.chunkId(), chunk.lsnDe(), chunk.lsnAte(),
                    chunk.tamanho(), List.of(), "SELADO");
        }
        try { desafios(entry, chunk.ciphertext()); }
        catch (Exception e) {
            logger.accept("ERRO pré-cálculo de posse " + chunk.chunkId() + ": " + e.getMessage());
        }
    }

    private synchronized List<Desafio> desafios(EntradaCatalogo entry, byte[] source)
            throws Exception {
        List<Desafio> result = new ArrayList<>();
        if (Files.exists(desafiosFile)) {
            for (String line : Files.readAllLines(desafiosFile, StandardCharsets.UTF_8)) {
                String[] p = line.split(";", -1);
                if (p.length == 5 && p[0].equals(entry.chunkId())) {
                    result.add(new Desafio(p[0], Long.parseLong(p[1]), Integer.parseInt(p[2]),
                            Wire.unb64(p[3]), p[4]));
                }
            }
        }
        if (result.size() >= Wire.DESAFIOS_POR_CHUNK) return result;
        byte[] ciphertext = source;
        if (ciphertext == null) {
            ciphertext = obterChunk(entry, catalog.copiasNaoMortas(entry.chunkId(), registry))
                    .ciphertext();
        }
        int length = Math.min(Wire.DESAFIO_BYTES, ciphertext.length);
        if (length <= 0) return result;
        for (int i = result.size(); i < Wire.DESAFIOS_POR_CHUNK; i++) {
            long start = length == ciphertext.length ? 0
                    : random.nextInt(ciphertext.length - length + 1);
            byte[] nonce = ChunkCrypto.randomBytes(32);
            byte[] sample = java.util.Arrays.copyOfRange(ciphertext, (int) start, (int) start + length);
            byte[] input = new byte[nonce.length + sample.length];
            System.arraycopy(nonce, 0, input, 0, nonce.length);
            System.arraycopy(sample, 0, input, nonce.length, sample.length);
            result.add(new Desafio(entry.chunkId(), start, length, nonce,
                    ChunkCrypto.sha256Hex(input)));
        }
        persistirDesafios(result.stream().map(Desafio::linha).toList(), entry.chunkId());
        return result;
    }

    private synchronized void persistirDesafios(List<String> newLines, String chunkId)
            throws IOException {
        List<String> lines = Files.exists(desafiosFile)
                ? new ArrayList<>(Files.readAllLines(desafiosFile, StandardCharsets.UTF_8))
                : new ArrayList<>();
        lines.removeIf(line -> line.startsWith(chunkId + ";"));
        lines.addAll(newLines);
        atomicWrite(desafiosFile, String.join("\n", lines) + "\n");
    }

    public void onInventario(String replica, List<String> chunkIds) throws IOException {
        boolean regressou = registry.consumirRegresso(replica);
        if (regressou) logger.accept("REGRESSO " + replica);
        Set<String> reported = new HashSet<>(chunkIds);
        for (String chunkId : reported) {
            if (catalog.obter(chunkId) == null) {
                protocol.publish("tpf-r-" + replica, "DELETE;" + chunkId);
            } else if (catalog.adicionarReplica(chunkId, replica)) {
                manifestChanged();
            }
            EntradaCatalogo present = catalog.obter(chunkId);
            if (present != null) writer.confirmarInventario(chunkId, replica, present.tamanho());
        }
        for (EntradaCatalogo entry : catalog.entradas()) {
            if (entry.replicas().contains(replica) && !reported.contains(entry.chunkId())) {
                catalog.removerReplica(entry.chunkId(), replica);
                manifestChanged();
            }
        }
        registry.inventario(replica, reported.size());
    }

    public synchronized long versaoManifesto() { return manifestVersion; }

    public int reparacoesEmCurso() {
        return writer.reparacoesEnCurso();
    }

    public void manifestChanged() {
        lastManifestAt = 0;
    }

    public synchronized void publicarManifesto(boolean force) throws Exception {
        byte[] plaintext = catalog.paraManifesto();
        byte[] hash = ChunkCrypto.sha256(plaintext);
        long now = System.currentTimeMillis();
        if (!force && lastManifestHash != null
                && MessageDigest.isEqual(hash, lastManifestHash)
                && now - lastManifestAt < Wire.MANIFESTO_MS) return;
        if (!force && lastManifestAt != 0 && now - lastManifestAt < Wire.MANIFESTO_MS
                && lastManifestHash != null && MessageDigest.isEqual(hash, lastManifestHash)) return;
        Sealed sealed = ChunkCrypto.seal(plaintext, masterKey);
        manifestVersion++;
        atomicWrite(versaoFile, Long.toString(manifestVersion));
        Wire.Manifesto manifesto = new Wire.Manifesto(manifestVersion, sealed.chunkId(),
                sealed.keyVersion(), sealed.salt(), sealed.nonce(), sealed.ciphertext());
        for (ReplicaRegistry.Snapshot replica : registry.snapshots()) {
            if (replica.estado() != ReplicaRegistry.Estado.MORTA) {
                protocol.publish("tpf-r-" + replica.id(), manifesto.encode());
            }
        }
        logger.accept("MANIFESTO " + manifestVersion);
        lastManifestHash = hash;
        lastManifestAt = now;
    }

    public synchronized void adotarVersaoManifesto(long versao) throws IOException {
        if (versao > manifestVersion) {
            manifestVersion = versao;
            atomicWrite(versaoFile, Long.toString(versao));
        }
    }

    private static void atomicWrite(Path path, String content) throws IOException {
        Path parent = path.toAbsolutePath().getParent();
        Files.createDirectories(parent);
        Path temp = Files.createTempFile(parent, path.getFileName().toString(), ".tmp");
        try {
            Files.writeString(temp, content, StandardCharsets.UTF_8);
            Files.move(temp, path, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    @Override public void close() {
        timer.shutdownNow();
        java.util.Arrays.fill(masterKey, (byte) 0);
    }
}
