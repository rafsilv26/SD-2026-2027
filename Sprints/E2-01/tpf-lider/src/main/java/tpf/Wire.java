package tpf;

import java.util.Base64;

public final class Wire {
    public static final int CHUNK_MAX_BYTES =
            Integer.getInteger("tpf.chunkMaxBytes", 65536);
    public static final int PAD_BYTES =
            Integer.getInteger("tpf.padBytes", 4096);
    public static final long SELAGEM_MS =
            Long.getLong("tpf.selagemMs", 5000L);
    public static final int PORTO = Integer.getInteger("tpf.porto", 8765);
    public static final long PERIODO_HB_MS = Long.getLong("tpf.periodoHbMs", 2000L);
    public static final long SUSPEITA_MS = Long.getLong("tpf.suspeitaMs", 6000L);
    public static final long MORTA_MS = Long.getLong("tpf.mortaMs", 10000L);
    public static final long TOKEN_VALIDADE_MS = Long.getLong("tpf.tokenValidadeMs", 600000L);
    public static volatile int R = Integer.getInteger("tpf.r", 3);
    public static final int W_MIN = Integer.getInteger("tpf.wMin", 2);
    public static final long ACK_TIMEOUT_MS = Long.getLong("tpf.ackTimeoutMs", 4000L);
    public static final int MAX_RONDAS = Integer.getInteger("tpf.maxRondas", 3);
    public static final long MARGEM_BYTES = Long.getLong("tpf.margemBytes", 65536L);
    public static final double ALFA = Double.parseDouble(
            System.getProperty("tpf.alfa", "1.0"));
    public static final long BACKOFF_MIN_MS = Long.getLong("tpf.backoffMinMs", 1000L);
    public static final long BACKOFF_MAX_MS = Long.getLong("tpf.backoffMaxMs", 30000L);
    public static final long RECONCILIACAO_MS = Long.getLong("tpf.reconciliacao", 5000L);
    public static final long MANIFESTO_MS = Long.getLong("tpf.manifesto", 30000L);
    public static final long ESPERA_MANIFESTO_MS = Long.getLong("tpf.esperaManifesto", 10000L);
    public static final int REPARACOES_POR_RONDA = Integer.getInteger("tpf.reparacoes", 20);
    public static final int DESAFIOS_POR_CHUNK = 8;
    public static final int DESAFIO_BYTES = 1024;
    public static final int KEY_VERSION = 1;

    public record Data(String replica, String pedido, String chunkId, int versaoChave,
                       byte[] salt, byte[] nonce, byte[] dados) {
        public String encode() {
            return "DATA;" + replica + ";" + pedido + ";" + chunkId + ";" + versaoChave + ";"
                    + b64(salt) + ";" + b64(nonce) + ";" + b64(dados);
        }
    }

    public record Fetch(String pedido, String chunkId) {
        public String encode() { return "FETCH;" + pedido + ";" + chunkId; }
    }

    public record Delete(String chunkId) {
        public String encode() { return "DELETE;" + chunkId; }
    }

    public record Manifesto(long versao, String chunkId, int versaoChave, byte[] salt,
                           byte[] nonce, byte[] dados) {
        public String encode() {
            return "MANIFESTO;" + versao + ";" + chunkId + ";" + versaoChave + ";"
                    + b64(salt) + ";" + b64(nonce) + ";" + b64(dados);
        }
    }

    public record Inventario(String replica, String pedido, java.util.List<String> chunkIds) {
        public String encode() {
            return "INVENTARIO;" + replica + ";" + pedido + ";" + chunkIds.size() + ";"
                    + String.join(",", chunkIds);
        }
    }

    public record PedidoManifesto(String pedido) {
        public String encode() { return "MANIFESTO?;" + pedido; }
    }

    public record PedidoInventario(String pedido) {
        public String encode() { return "INVENTARIO?;" + pedido; }
    }

    public record DesafioPosse(String pedido, String chunkId, long inicio, long comprimento,
                               byte[] nonce) {
        public String encode() {
            return "POSSE?;" + pedido + ";" + chunkId + ";" + inicio + ";" + comprimento
                    + ";" + b64(nonce);
        }
    }

    public record RespostaPosse(String replica, String pedido, String digest) {
        public String encode() { return "POSSE;" + replica + ";" + pedido + ";" + digest; }
    }

    private Wire() {
    }

    public static String b64(byte[] value) {
        return Base64.getEncoder().encodeToString(value);
    }

    public static byte[] unb64(String value) {
        return Base64.getDecoder().decode(value);
    }

    public static Data decodeData(String wire) {
        String[] p = wire.split(";", -1);
        if (p.length != 8 || !p[0].equals("DATA")) throw new IllegalArgumentException("DATA inválida");
        return new Data(p[1], p[2], p[3], Integer.parseInt(p[4]),
                unb64(p[5]), unb64(p[6]), unb64(p[7]));
    }

    public static Fetch decodeFetch(String wire) {
        String[] p = wire.split(";", -1);
        if (p.length != 3 || !p[0].equals("FETCH")) throw new IllegalArgumentException("FETCH inválido");
        return new Fetch(p[1], p[2]);
    }

    public static Delete decodeDelete(String wire) {
        String[] p = wire.split(";", -1);
        if (p.length != 2 || !p[0].equals("DELETE")) throw new IllegalArgumentException("DELETE inválido");
        return new Delete(p[1]);
    }

    public static Manifesto decodeManifesto(String wire) {
        String[] p = wire.split(";", -1);
        if (p.length != 7 || !p[0].equals("MANIFESTO"))
            throw new IllegalArgumentException("MANIFESTO inválido");
        return new Manifesto(Long.parseLong(p[1]), p[2], Integer.parseInt(p[3]),
                unb64(p[4]), unb64(p[5]), unb64(p[6]));
    }

    public static Inventario decodeInventario(String wire) {
        String[] p = wire.split(";", -1);
        if (p.length != 5 || !p[0].equals("INVENTARIO"))
            throw new IllegalArgumentException("INVENTARIO inválido");
        java.util.List<String> ids = p[4].isEmpty() ? java.util.List.of()
                : java.util.List.of(p[4].split(",", -1));
        if (Integer.parseInt(p[3]) != ids.size()) throw new IllegalArgumentException("Contagem INVENTARIO inválida");
        return new Inventario(p[1], p[2], ids);
    }

    public static PedidoManifesto decodePedidoManifesto(String wire) {
        String[] p = wire.split(";", -1);
        if (p.length != 2 || !p[0].equals("MANIFESTO?"))
            throw new IllegalArgumentException("MANIFESTO? inválido");
        return new PedidoManifesto(p[1]);
    }

    public static PedidoInventario decodePedidoInventario(String wire) {
        String[] p = wire.split(";", -1);
        if (p.length != 2 || !p[0].equals("INVENTARIO?"))
            throw new IllegalArgumentException("INVENTARIO? inválido");
        return new PedidoInventario(p[1]);
    }

    public static DesafioPosse decodeDesafioPosse(String wire) {
        String[] p = wire.split(";", -1);
        if (p.length != 6 || !p[0].equals("POSSE?"))
            throw new IllegalArgumentException("POSSE? inválido");
        return new DesafioPosse(p[1], p[2], Long.parseLong(p[3]), Long.parseLong(p[4]), unb64(p[5]));
    }

    public static RespostaPosse decodeRespostaPosse(String wire) {
        String[] p = wire.split(";", -1);
        if (p.length != 4 || !p[0].equals("POSSE")) throw new IllegalArgumentException("POSSE inválido");
        return new RespostaPosse(p[1], p[2], p[3]);
    }

    public static void validar() {
        if (CHUNK_MAX_BYTES <= 0 || PAD_BYTES <= 0 || SELAGEM_MS < 0
                || PORTO < 1 || PORTO > 65535 || PERIODO_HB_MS <= 0
                || SUSPEITA_MS < PERIODO_HB_MS || MORTA_MS <= SUSPEITA_MS
                || TOKEN_VALIDADE_MS <= 0 || R <= 0 || W_MIN <= 0 || W_MIN > R
                || ACK_TIMEOUT_MS <= 0 || MAX_RONDAS <= 0 || MARGEM_BYTES < 0
                || !Double.isFinite(ALFA) || ALFA < 0
                || BACKOFF_MIN_MS <= 0 || BACKOFF_MAX_MS < BACKOFF_MIN_MS
                || RECONCILIACAO_MS <= 0 || MANIFESTO_MS <= 0 || ESPERA_MANIFESTO_MS <= 0
                || REPARACOES_POR_RONDA <= 0) {
            throw new IllegalArgumentException("Parâmetros tpf.* inválidos");
        }
    }

    public static int ackNecessarios() {
        return Math.max(W_MIN, R / 2 + 1);
    }
}
