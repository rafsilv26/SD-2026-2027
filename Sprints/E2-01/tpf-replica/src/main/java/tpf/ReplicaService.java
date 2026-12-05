package tpf;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class ReplicaService implements WebSocket.Listener, AutoCloseable {
    private final String id;
    private final URI uri;
    private final long quota;
    private final Path data;
    private final Path eventos;
    private final KeyPair keys;
    private final HttpClient http = HttpClient.newHttpClient();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
    private volatile WebSocket socket;
    private volatile boolean authenticated;
    private volatile boolean registered;
    private volatile long usados;
    private volatile long backoff = WireConstants.BACKOFF_MIN_MS;
    private volatile String token;
    private volatile CompletableFuture<WebSocket> connecting;
    private boolean reconnectScheduled;
    private final StringBuilder fragmentedText = new StringBuilder();

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 4) {
            System.err.println("Uso: ReplicaService <id> <url> <quotaBytes> [token]");
            System.exit(2);
        }
        String id = args[0];
        long quota = Long.parseLong(args[2]);
        if (quota < 0) throw new IllegalArgumentException("quotaBytes não pode ser negativa");
        ReplicaService service = new ReplicaService(id, URI.create(args[1]), quota,
                args.length == 4 ? args[3] : null);
        Runtime.getRuntime().addShutdownHook(new Thread(service::close));
        service.connect();
    }

    public ReplicaService(String id, URI uri, long quota, String token) throws Exception {
        if (!id.matches("[A-Za-z0-9._-]{1,64}")) throw new IllegalArgumentException("id inválido");
        if (!"ws".equalsIgnoreCase(uri.getScheme()) && !"wss".equalsIgnoreCase(uri.getScheme()))
            throw new IllegalArgumentException("URL deve usar ws:// ou wss://");
        this.id = id;
        this.uri = uri;
        this.quota = quota;
        this.token = token;
        this.data = Path.of("dados-" + id);
        Files.createDirectories(data);
        this.eventos = Path.of("eventos-" + id + ".txt");
        this.keys = carregarOuCriarChaves();
        this.registered = Files.exists(data.resolve("registado"));
        this.usados = calcularUsados();
        if (WireConstants.PERIODO_HB_MS <= 0 || WireConstants.BACKOFF_MIN_MS <= 0
                || WireConstants.BACKOFF_MAX_MS < WireConstants.BACKOFF_MIN_MS)
            throw new IllegalArgumentException("Parâmetros tpf.* inválidos");
        scheduler.scheduleAtFixedRate(() -> {
            WebSocket ws = socket;
            if (authenticated && ws != null && !ws.isOutputClosed())
                ws.sendText("PUB;tpf-lider;HB;" + id + ";" + usados + ";" + quota, true);
        }, 0, WireConstants.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
    }

    private synchronized void connect() {
        if (connecting != null && !connecting.isDone()) return;
        connecting = http.newWebSocketBuilder().buildAsync(uri, this);
        connecting.whenComplete((ws, failure) -> {
            if (failure != null) agendarReligacao();
        });
    }

    @Override public void onOpen(WebSocket webSocket) {
        socket = webSocket;
        authenticated = false;
        evento("LIGADO");
        String ola = registered ? "OLA;" + id : "OLA;" + id + ";"
                + Base64.getEncoder().encodeToString(keys.getPublic().getEncoded()) + ";"
                + (token == null ? "" : token);
        webSocket.sendText(ola, true);
        webSocket.request(1);
    }

    @Override public synchronized CompletableFuture<?> onText(WebSocket ws, CharSequence data, boolean last) {
        fragmentedText.append(data);
        if (!last) {
            ws.request(1);
            return CompletableFuture.completedFuture(null);
        }
        String message = fragmentedText.toString();
        fragmentedText.setLength(0);
        if (message.equals("AUTENTICADA")) {
            authenticated = true;
            registered = true;
            token = null;
            backoff = WireConstants.BACKOFF_MIN_MS;
            try { Files.writeString(dataPathMarker(), "ok", StandardCharsets.UTF_8); }
            catch (IOException e) { evento("ERRO marcador de registo: " + e.getMessage()); }
            ws.sendText("SUB;tpf-r-" + id, true);
            ws.sendText("SUB;tpf-ctl", true);
            publicarInventario();
        } else if (message.startsWith("DESAFIO;")) {
            try {
                String nonce = message.substring("DESAFIO;".length());
                Signature signer = Signature.getInstance("Ed25519");
                signer.initSign(keys.getPrivate());
                signer.update(("tpf-registo|" + id + "|" + nonce).getBytes(StandardCharsets.UTF_8));
                String proof = Base64.getEncoder().encodeToString(signer.sign());
                ws.sendText("PROVA;" + id + ";" + proof, true);
            } catch (Exception e) {
                evento("ERRO assinatura: " + e.getMessage());
                ws.abort();
            }
        } else if (message.startsWith("PUB;")) {
            String[] fields = message.split(";", 3);
            if (fields.length == 3 && (fields[1].equals("tpf-r-" + id) || fields[1].equals("tpf-ctl"))) {
                if (fields[2].startsWith("STORE;")) processarStore(fields[2]);
            }
        }
        ws.request(1);
        return CompletableFuture.completedFuture(null);
    }

    @Override public CompletableFuture<?> onBinary(WebSocket ws, ByteBuffer data, boolean last) {
        evento("ERRO mensagem binária");
        ws.abort();
        return CompletableFuture.completedFuture(null);
    }

    @Override public void onError(WebSocket ws, Throwable error) {
        authenticated = false;
        evento("ERRO " + error.getMessage());
        ws.abort();
        agendarReligacao();
    }

    @Override public CompletableFuture<?> onClose(WebSocket ws, int statusCode, String reason) {
        authenticated = false;
        evento("DESLIGADO");
        agendarReligacao();
        return CompletableFuture.completedFuture(null);
    }

    private void publicarInventario() {
        try (var files = Files.list(data)) {
            String ids = files.filter(p -> p.getFileName().toString().endsWith(".bin"))
                    .map(p -> p.getFileName().toString().replaceFirst("\\.bin$", ""))
                    .sorted().collect(java.util.stream.Collectors.joining(","));
            publicar("INVENTARIO;" + id + ";" + ids);
        } catch (IOException e) { evento("ERRO inventário: " + e.getMessage()); }
    }

    private synchronized void processarStore(String wire) {
        String[] p = wire.split(";", 4);
        if (p.length != 4) { evento("ERRO STORE inválido"); return; }
        String chunkId = p[1];
        if (!chunkId.matches("[0-9a-f]{64}")) { evento("ERRO chunkId inválido"); return; }
        try {
            byte[] hdr = Base64.getDecoder().decode(p[2]);
            byte[] bin = Base64.getDecoder().decode(p[3]);
            Path binPath = data.resolve(chunkId + ".bin");
            Path hdrPath = data.resolve(chunkId + ".hdr");
            if (Files.exists(binPath) && Files.exists(hdrPath)) {
                byte[] existing = Files.readAllBytes(binPath);
                if (ChunkHash.sha256(existing).equals(chunkId)) {
                    evento("STORE " + chunkId);
                    publicar("ACK;" + id + ";" + chunkId + ";" + chunkId);
                    return;
                }
                throw new IOException("cópia existente tem hash inválido");
            }
            if (usados + bin.length > quota) {
                evento("QUOTA " + chunkId);
                return;
            }
            if (!ChunkHash.sha256(bin).equals(chunkId)) {
                evento("ERRO hash inválido " + chunkId);
                return;
            }
            Path binTmp = Files.createTempFile(data, chunkId, ".bin.tmp");
            Path hdrTmp = Files.createTempFile(data, chunkId, ".hdr.tmp");
            boolean binInstalled = false;
            try {
                Files.write(binTmp, bin);
                Files.write(hdrTmp, hdr);
                Files.move(binTmp, binPath, StandardCopyOption.ATOMIC_MOVE);
                binInstalled = true;
                Files.move(hdrTmp, hdrPath, StandardCopyOption.ATOMIC_MOVE);
            } catch (IOException e) {
                if (binInstalled) Files.deleteIfExists(binPath);
                throw e;
            } finally {
                Files.deleteIfExists(binTmp);
                Files.deleteIfExists(hdrTmp);
            }
            usados += bin.length;
            evento("STORE " + chunkId);
            publicar("ACK;" + id + ";" + chunkId + ";" + ChunkHash.sha256(bin));
        } catch (Exception e) { evento("ERRO STORE " + e.getMessage()); }
    }

    private void publicar(String msg) {
        WebSocket ws = socket;
        if (authenticated && ws != null && !ws.isOutputClosed())
            ws.sendText("PUB;tpf-lider;" + msg, true);
    }

    private synchronized void agendarReligacao() {
        if (scheduler.isShutdown() || reconnectScheduled
                || connecting != null && !connecting.isDone()) return;
        reconnectScheduled = true;
        long wait = backoff;
        evento("RELIGAR " + wait);
        backoff = backoff >= WireConstants.BACKOFF_MAX_MS / 2
                ? WireConstants.BACKOFF_MAX_MS
                : Math.min(WireConstants.BACKOFF_MAX_MS, backoff * 2);
        scheduler.schedule(() -> {
            synchronized (ReplicaService.this) { reconnectScheduled = false; }
            connect();
        }, wait, TimeUnit.MILLISECONDS);
    }

    private KeyPair carregarOuCriarChaves() throws Exception {
        Path priv = data.resolve("chave.pk8");
        Path pub = data.resolve("chave.x509");
        if (Files.exists(priv) && Files.exists(pub)) {
            ownerOnly(priv);
            ownerOnly(pub);
            KeyFactory factory = KeyFactory.getInstance("Ed25519");
            return new KeyPair(factory.generatePublic(new X509EncodedKeySpec(Files.readAllBytes(pub))),
                    factory.generatePrivate(new PKCS8EncodedKeySpec(Files.readAllBytes(priv))));
        }
        KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        KeyPair pair = generator.generateKeyPair();
        Files.write(priv, pair.getPrivate().getEncoded());
        Files.write(pub, pair.getPublic().getEncoded());
        ownerOnly(priv);
        ownerOnly(pub);
        return pair;
    }

    private long calcularUsados() throws IOException {
        try (var paths = Files.list(data)) {
            return paths.filter(path -> path.getFileName().toString().endsWith(".bin"))
                    .mapToLong(path -> {
                        try { return Files.size(path); }
                        catch (IOException e) { throw new java.io.UncheckedIOException(e); }
                    }).sum();
        }
    }

    private void ownerOnly(Path path) throws IOException {
        try {
            Files.setPosixFilePermissions(path, PosixFilePermissions.fromString("rw-------"));
        } catch (UnsupportedOperationException e) {
            path.toFile().setReadable(false, false);
            path.toFile().setReadable(true, true);
            path.toFile().setWritable(false, false);
            path.toFile().setWritable(true, true);
        }
    }

    private Path dataPathMarker() { return data.resolve("registado"); }
    private synchronized void evento(String event) {
        try { Files.writeString(eventos, System.currentTimeMillis() + ";" + event + "\n",
                StandardCharsets.UTF_8, java.nio.file.StandardOpenOption.CREATE,
                java.nio.file.StandardOpenOption.APPEND); }
        catch (IOException e) { System.err.println("ERRO ao escrever eventos da réplica: " + e.getMessage()); }
    }

    @Override public void close() {
        if (socket != null) socket.sendClose(WebSocket.NORMAL_CLOSURE, "shutdown");
        scheduler.shutdownNow();
    }

    private static final class WireConstants {
        static final long PERIODO_HB_MS = Long.getLong("tpf.periodoHbMs", 2000L);
        static final long BACKOFF_MIN_MS = Long.getLong("tpf.backoffMinMs", 1000L);
        static final long BACKOFF_MAX_MS = Long.getLong("tpf.backoffMaxMs", 30000L);
    }

    private static final class ChunkHash {
        static String sha256(byte[] value) throws Exception {
            byte[] digest = java.security.MessageDigest.getInstance("SHA-256").digest(value);
            return java.util.HexFormat.of().formatHex(digest);
        }
    }
}
