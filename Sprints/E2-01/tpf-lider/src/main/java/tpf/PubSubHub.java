package tpf;

import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

public final class PubSubHub extends WebSocketServer {
    private enum EstadoLigacao { NOVA, DESAFIADA, AUTENTICADA }
    private static final class Sessao {
        EstadoLigacao estado = EstadoLigacao.NOVA;
        String id;
        String nonceB64;
        PublicKey chave;
        boolean novoRegisto;
        String token;
    }

    private final Path replicasFile;
    private final Consumer<String> logger;
    private final BiConsumer<String, String> mensagemLider;
    private final Map<String, PublicKey> chaves = new ConcurrentHashMap<>();
    public final Map<String, Long> tokens = new ConcurrentHashMap<>();
    private final Map<WebSocket, Sessao> sessoes = new ConcurrentHashMap<>();
    public final Map<String, Set<WebSocket>> subscricoes = new ConcurrentHashMap<>();
    private final SecureRandom random = new SecureRandom();

    public PubSubHub(Path base, Consumer<String> logger, BiConsumer<String, String> mensagemLider)
            throws IOException {
        super(new InetSocketAddress(Wire.PORTO));
        this.replicasFile = base.resolve("replicas.txt");
        this.logger = logger;
        this.mensagemLider = mensagemLider;
        carregarChaves();
    }

    public String gerarToken() {
        long agora = System.currentTimeMillis();
        synchronized (tokens) {
            tokens.entrySet().removeIf(entry -> agora - entry.getValue() >= Wire.TOKEN_VALIDADE_MS);
            byte[] raw = new byte[32];
            random.nextBytes(raw);
            String token = Base64.getUrlEncoder().withoutPadding().encodeToString(raw);
            tokens.put(token, agora);
            return token;
        }
    }

    @Override public void onOpen(WebSocket conn, ClientHandshake handshake) {
        sessoes.put(conn, new Sessao());
    }

    @Override public void onMessage(WebSocket conn, String message) {
        Sessao s = sessoes.get(conn);
        if (s == null) { erro(conn, "mensagem sem sessão"); return; }
        try {
            String[] p = message.split(";", 4);
            if (s.estado == EstadoLigacao.NOVA) {
                if (p[0].equals("OLA") && (p.length == 2 || p.length == 4)) {
                    iniciarDesafio(conn, s, p);
                    return;
                }
                erro(conn, "mensagem antes de OLA");
                return;
            }
            if (s.estado == EstadoLigacao.DESAFIADA) {
                if (p.length != 3 || !p[0].equals("PROVA") || !s.id.equals(p[1])) {
                    erro(conn, "PROVA inválida ou fora de ordem");
                    return;
                }
                if (!verificarProva(s, p[2])) {
                    erro(conn, "assinatura inválida");
                    return;
                }
                if (s.novoRegisto) {
                    synchronized (tokens) {
                        Long tokenCriado = tokens.get(s.token);
                        if (tokenCriado == null
                                || System.currentTimeMillis() - tokenCriado >= Wire.TOKEN_VALIDADE_MS) {
                            tokens.remove(s.token);
                            erro(conn, "token inválido, usado ou expirado");
                            return;
                        }
                        synchronized (chaves) {
                            if (chaves.containsKey(s.id)) { erro(conn, "id já registado"); return; }
                            chaves.put(s.id, s.chave);
                            try { gravarChaves(); }
                            catch (IOException e) { chaves.remove(s.id); throw e; }
                            tokens.remove(s.token);
                        }
                    }
                }
                s.estado = EstadoLigacao.AUTENTICADA;
                conn.send("AUTENTICADA");
                return;
            }
            if (p[0].equals("OLA")) { erro(conn, "segundo OLA"); return; }
            if (p[0].equals("SUB") && p.length == 2) {
                if (!p[1].equals("tpf-ctl") && !p[1].equals("tpf-r-" + s.id)) {
                    erro(conn, "subscrição não autorizada");
                    return;
                }
                subscricoes.computeIfAbsent(p[1], ignored -> ConcurrentHashMap.newKeySet()).add(conn);
            } else if (p[0].equals("PUB") && p.length == 4) {
                if (!p[1].equals("tpf-lider")) {
                    erro(conn, "publicação não autorizada");
                    return;
                }
                mensagemLider.accept(s.id, p[2] + ";" + p[3]);
            } else {
                erro(conn, "mensagem fora do protocolo");
            }
        } catch (Exception e) {
            logger.accept("ERRO hub " + e.getMessage());
            conn.close(1008, "protocolo inválido");
        }
    }

    private void iniciarDesafio(WebSocket conn, Sessao s, String[] p) throws Exception {
        s.id = p[1];
        if (!s.id.matches("[A-Za-z0-9._-]{1,64}")) { erro(conn, "id inválido"); return; }
        PublicKey existing = chaves.get(s.id);
        if (p.length == 4) {
            if (existing != null) {
                PublicKey supplied = decodificarChave(p[2]);
                if (!java.util.Arrays.equals(existing.getEncoded(), supplied.getEncoded())) {
                    erro(conn, "chave diferente para id registado");
                    return;
                }
                erro(conn, "id já registado, usar OLA;<id>");
                return;
            }
            s.chave = decodificarChave(p[2]);
            s.token = p[3];
            s.novoRegisto = true;
        } else {
            if (existing == null) { erro(conn, "réplica desconhecida"); return; }
            s.chave = existing;
        }
        byte[] nonce = new byte[32];
        random.nextBytes(nonce);
        s.nonceB64 = Base64.getEncoder().encodeToString(nonce);
        s.estado = EstadoLigacao.DESAFIADA;
        conn.send("DESAFIO;" + s.nonceB64);
    }

    public boolean verificarProva(Sessao s, String assinaturaB64) {
        try {
            boolean valid = verificarProva(s.id, s.nonceB64, s.chave, assinaturaB64);
            s.nonceB64 = null;
            return valid;
        } catch (Exception e) {
            s.nonceB64 = null;
            return false;
        }
    }

    public boolean verificarProva(String id, String nonceB64, PublicKey chave,
                                  String assinaturaB64) {
        try {
            Signature signature = Signature.getInstance("Ed25519");
            signature.initVerify(chave);
            signature.update(("tpf-registo|" + id + "|" + nonceB64)
                    .getBytes(StandardCharsets.UTF_8));
            return signature.verify(Base64.getDecoder().decode(assinaturaB64));
        } catch (Exception e) {
            return false;
        }
    }

    public void publish(String topico, String mensagem) {
        Set<WebSocket> destinos = subscricoes.getOrDefault(topico, Set.of());
        String wire = "PUB;" + topico + ";" + mensagem;
        for (WebSocket ws : destinos) if (ws.isOpen()) ws.send(wire);
    }

    public void desligarReplica(String id) {
        sessoes.forEach((ws, s) -> { if (id.equals(s.id)) ws.close(1000, "réplica removida"); });
        synchronized (chaves) {
            PublicKey removida = chaves.remove(id);
            try { gravarChaves(); }
            catch (IOException e) {
                if (removida != null) chaves.put(id, removida);
                throw new IllegalStateException(e);
            }
        }
    }

    public Set<String> replicaIds() { return Set.copyOf(chaves.keySet()); }

    @Override public void onClose(WebSocket conn, int code, String reason, boolean remote) {
        sessoes.remove(conn);
        subscricoes.values().forEach(set -> set.remove(conn));
    }
    @Override public void onError(WebSocket conn, Exception ex) {
        logger.accept("ERRO hub " + ex.getMessage());
    }
    @Override public void onStart() { logger.accept("PUBSUB a escutar na porta " + getPort()); }
    @Override public void onMessage(WebSocket conn, java.nio.ByteBuffer message) {
        erro(conn, "mensagens binárias não suportadas");
    }

    private void erro(WebSocket ws, String motivo) {
        logger.accept("ERRO " + motivo);
        ws.close(1008, motivo);
    }

    private PublicKey decodificarChave(String b64) throws Exception {
        return KeyFactory.getInstance("Ed25519").generatePublic(
                new X509EncodedKeySpec(Base64.getDecoder().decode(b64)));
    }
    private void carregarChaves() throws IOException {
        if (!Files.exists(replicasFile)) return;
        for (String line : Files.readAllLines(replicasFile, StandardCharsets.UTF_8)) {
            if (line.isBlank()) continue;
            String[] p = line.split(";", -1);
            if (p.length != 2) throw new IOException("Formato inválido em replicas.txt");
            try { chaves.put(p[0], decodificarChave(p[1])); }
            catch (Exception e) { throw new IOException("Chave inválida em replicas.txt", e); }
        }
    }
    private void gravarChaves() throws IOException {
        Path parent = replicasFile.toAbsolutePath().getParent();
        Files.createDirectories(parent);
        Path temp = Files.createTempFile(parent, "replicas-", ".tmp");
        try {
            Files.write(temp, chaves.entrySet().stream().map(e -> e.getKey() + ";"
                    + Base64.getEncoder().encodeToString(e.getValue().getEncoded())).toList(),
                    StandardCharsets.UTF_8);
            Files.move(temp, replicasFile, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } finally { Files.deleteIfExists(temp); }
    }
}
