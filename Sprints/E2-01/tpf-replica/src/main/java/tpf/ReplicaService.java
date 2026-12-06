package tpf;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.channels.FileChannel;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.StandardOpenOption;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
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
    private volatile long manifestoVersion = -1;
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
        this.manifestoVersion = carregarVersaoManifesto();
        if (WireConstants.PERIODO_HB_MS <= 0 || WireConstants.BACKOFF_MIN_MS <= 0
                || WireConstants.BACKOFF_MAX_MS < WireConstants.BACKOFF_MIN_MS)
            throw new IllegalArgumentException("Parâmetros tpf.* inválidos");
        scheduler.scheduleAtFixedRate(() -> {
            WebSocket ws = socket;
            if (authenticated && ws != null && !ws.isOutputClosed())
                ws.sendText("PUB;tpf-lider;HB;" + id + ";" + usados + ";" + quota + ";"
                        + Math.max(0, manifestoVersion), true);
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
                processarComando(fields[2]);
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
            String ids = files.map(p -> p.getFileName().toString())
                    .filter(name -> name.matches("[0-9a-f]{64}\\.bin"))
                    .map(name -> name.substring(0, name.length() - 4))
                    .sorted().collect(java.util.stream.Collectors.joining(","));
            publicar("INVENTARIO;" + id + ";" + ids);
        } catch (IOException e) { evento("ERRO inventário: " + e.getMessage()); }
    }

    private void processarComando(String wire) {
        String[] fields = wire.split(";", -1);
        switch (fields[0]) {
            case "STORE" -> processarStore(wire);
            case "FETCH" -> processarFetch(fields);
            case "DELETE" -> processarDelete(fields);
            case "MANIFESTO" -> processarManifesto(fields);
            case "MANIFESTO?" -> processarConsultaManifesto(fields);
            case "INVENTARIO?" -> processarConsultaInventario(fields);
            case "POSSE?" -> processarConsultaPosse(fields);
            default -> {
            }
        }
    }

    private synchronized void processarFetch(String[] fields) {
        if (fields.length != 3 || !campoWireValido(fields[1]) || !chunkIdValido(fields[2])) {
            evento("ERRO FETCH inválido");
            return;
        }
        String chunkId = fields[2];
        try {
            Path binPath = data.resolve(chunkId + ".bin");
            Path hdrPath = data.resolve(chunkId + ".hdr");
            if (!Files.isRegularFile(binPath) || !Files.isRegularFile(hdrPath)) {
                evento("FETCH indisponível " + chunkId);
                return;
            }
            String[] header = Files.readString(hdrPath, StandardCharsets.UTF_8).split(";", -1);
            if (header.length != 3) throw new IOException("cabeçalho inválido");
            byte[] encrypted = Files.readAllBytes(binPath);
            publicar("DATA;" + id + ";" + fields[1] + ";" + chunkId + ";" + header[0] + ";"
                    + header[1] + ";" + header[2] + ";" + Base64.getEncoder().encodeToString(encrypted));
            evento("FETCH " + chunkId);
        } catch (Exception e) {
            evento("ERRO FETCH " + chunkId + ": " + e.getMessage());
        }
    }

    private synchronized void processarDelete(String[] fields) {
        if (fields.length != 2 || !chunkIdValido(fields[1])) {
            evento("ERRO DELETE inválido");
            return;
        }
        String chunkId = fields[1];
        Path binPath = data.resolve(chunkId + ".bin");
        Path hdrPath = data.resolve(chunkId + ".hdr");
        long binSize = 0;
        boolean binDeleted = false;
        try {
            if (Files.exists(binPath)) binSize = Files.size(binPath);
            binDeleted = Files.deleteIfExists(binPath);
            if (binDeleted) usados = Math.max(0, usados - binSize);
            boolean hdrDeleted = Files.deleteIfExists(hdrPath);
            if (binDeleted || hdrDeleted) evento("REMOVIDO " + chunkId);
            else evento("REMOVIDO inexistente " + chunkId);
        } catch (IOException e) {
            if (!binDeleted && !Files.exists(binPath) && binSize > 0)
                usados = Math.max(0, usados - binSize);
            evento("ERRO DELETE " + chunkId + ": " + e.getMessage());
        }
    }

    private synchronized void processarManifesto(String[] fields) {
        try {
            validarManifesto(fields);
            long version = Long.parseLong(fields[1]);
            if (version <= manifestoVersion) {
                evento("MANIFESTO ignorado versão " + version);
                return;
            }
            Path manifestoPath = data.resolve("manifesto.bin");
            byte[] content = String.join(";", fields).getBytes(StandardCharsets.UTF_8);
            writeAtomically(manifestoPath, content);
            manifestoVersion = version;
            evento("MANIFESTO " + version);
        } catch (Exception e) {
            evento("ERRO MANIFESTO: " + e.getMessage());
        }
    }

    private synchronized void processarConsultaManifesto(String[] fields) {
        if (fields.length != 2 || !campoWireValido(fields[1])) {
            evento("ERRO MANIFESTO? inválido");
            return;
        }
        Path manifestoPath = data.resolve("manifesto.bin");
        try {
            if (!Files.isRegularFile(manifestoPath)) {
                evento("MANIFESTO indisponível pedido " + fields[1]);
                return;
            }
            String manifesto = Files.readString(manifestoPath, StandardCharsets.UTF_8);
            validarManifesto(manifesto.split(";", -1));
            publicar(manifesto);
            evento("MANIFESTO? " + fields[1]);
        } catch (Exception e) {
            evento("ERRO MANIFESTO? " + e.getMessage());
        }
    }

    private synchronized void processarConsultaInventario(String[] fields) {
        if (fields.length != 2 || !campoWireValido(fields[1])) {
            evento("ERRO INVENTARIO? inválido");
            return;
        }
        try {
            java.util.List<String> ids;
            try (var paths = Files.list(data)) {
                ids = paths.map(p -> p.getFileName().toString())
                        .filter(name -> name.matches("[0-9a-f]{64}\\.bin"))
                        .map(name -> name.substring(0, name.length() - 4))
                        .sorted().toList();
            }
            publicar("INVENTARIO;" + id + ";" + fields[1] + ";" + ids.size() + ";"
                    + String.join(",", ids));
            evento("INVENTARIO? " + fields[1]);
        } catch (IOException e) {
            evento("ERRO INVENTARIO? " + e.getMessage());
        }
    }

    private synchronized void processarConsultaPosse(String[] fields) {
        if (fields.length != 6 || !campoWireValido(fields[1]) || !chunkIdValido(fields[2])
                || !campoWireValido(fields[5])) {
            evento("ERRO POSSE? inválido");
            return;
        }
        try {
            long inicio = Long.parseLong(fields[3]);
            long comprimento = Long.parseLong(fields[4]);
            if (inicio < 0 || comprimento < 0) throw new IllegalArgumentException("intervalo negativo");
            Path binPath = data.resolve(fields[2] + ".bin");
            if (!Files.isRegularFile(binPath)) {
                evento("POSSE indisponível " + fields[2]);
                return;
            }
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] nonce = Base64.getDecoder().decode(fields[5]);
            if (nonce.length == 0) throw new IllegalArgumentException("nonce vazio");
            digest.update(nonce);
            try (FileChannel channel = FileChannel.open(binPath, StandardOpenOption.READ)) {
                long size = channel.size();
                if (inicio > size || comprimento > size - inicio)
                    throw new IllegalArgumentException("intervalo fora do chunk");
                channel.position(inicio);
                ByteBuffer buffer = ByteBuffer.allocate(8192);
                long remaining = comprimento;
                while (remaining > 0) {
                    buffer.clear();
                    buffer.limit((int) Math.min(buffer.capacity(), remaining));
                    int count = channel.read(buffer);
                    if (count < 0) throw new IOException("chunk truncado");
                    if (count == 0) continue;
                    digest.update(buffer.array(), 0, count);
                    remaining -= count;
                }
            }
            publicar("POSSE;" + id + ";" + fields[1] + ";" + java.util.HexFormat.of().formatHex(digest.digest()));
            evento("POSSE? " + fields[2]);
        } catch (Exception e) {
            evento("ERRO POSSE?: " + e.getMessage());
        }
    }

    private void validarManifesto(String[] fields) throws Exception {
        if (fields.length != 7 || !fields[0].equals("MANIFESTO")
                || !numeroNaoNegativo(fields[1]) || !chunkIdValido(fields[2])
                || !inteiroNaoNegativo(fields[3]))
            throw new IllegalArgumentException("campos inválidos");
        validarBase64(fields[4]);
        validarBase64(fields[5]);
        validarBase64(fields[6]);
    }

    private void validarHeader(String[] header) throws Exception {
        if (header.length != 3 || !inteiroNaoNegativo(header[0]))
            throw new IllegalArgumentException("cabeçalho inválido");
        validarBase64(header[1]);
        validarBase64(header[2]);
    }

    private void validarBase64(String value) {
        if (value.isEmpty() || Base64.getDecoder().decode(value).length == 0)
            throw new IllegalArgumentException("campo Base64 vazio");
    }

    private boolean numeroNaoNegativo(String value) {
        try {
            return Long.parseLong(value) >= 0;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private boolean inteiroNaoNegativo(String value) {
        try {
            return Integer.parseInt(value) >= 0;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private boolean campoWireValido(String value) {
        return value != null && !value.isEmpty() && value.length() <= 256
                && value.chars().noneMatch(c -> c == ';' || c == '\r' || c == '\n');
    }

    private boolean chunkIdValido(String value) {
        return value != null && value.matches("[0-9a-f]{64}");
    }

    private long carregarVersaoManifesto() {
        Path manifestoPath = data.resolve("manifesto.bin");
        if (!Files.isRegularFile(manifestoPath)) return -1;
        try {
            String[] fields = Files.readString(manifestoPath, StandardCharsets.UTF_8).split(";", -1);
            validarManifesto(fields);
            return Long.parseLong(fields[1]);
        } catch (Exception e) {
            evento("ERRO manifesto persistido: " + e.getMessage());
            return -1;
        }
    }

    private void writeAtomically(Path target, byte[] contents) throws IOException {
        Path temp = Files.createTempFile(data, "manifesto-", ".tmp");
        try {
            Files.write(temp, contents);
            Files.move(temp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temp);
        }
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
            if (Boolean.getBoolean("tpf.falha3")) {
                publicar("ACK;" + id + ";" + chunkId + ";" + ChunkHash.sha256(bin));
                evento("FALHA3_ACK_ANTES_GRAVACAO " + chunkId);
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
