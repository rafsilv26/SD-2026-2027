package tpf;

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
    public static final int R = Integer.getInteger("tpf.r", 3);
    public static final int W_MIN = Integer.getInteger("tpf.wMin", 2);
    public static final long ACK_TIMEOUT_MS = Long.getLong("tpf.ackTimeoutMs", 4000L);
    public static final int MAX_RONDAS = Integer.getInteger("tpf.maxRondas", 3);
    public static final long MARGEM_BYTES = Long.getLong("tpf.margemBytes", 65536L);
    public static final double ALFA = Double.parseDouble(
            System.getProperty("tpf.alfa", "1.0"));
    public static final long BACKOFF_MIN_MS = Long.getLong("tpf.backoffMinMs", 1000L);
    public static final long BACKOFF_MAX_MS = Long.getLong("tpf.backoffMaxMs", 30000L);
    public static final int KEY_VERSION = 1;

    private Wire() {
    }

    public static void validar() {
        if (CHUNK_MAX_BYTES <= 0 || PAD_BYTES <= 0 || SELAGEM_MS < 0
                || PORTO < 1 || PORTO > 65535 || PERIODO_HB_MS <= 0
                || SUSPEITA_MS < PERIODO_HB_MS || MORTA_MS <= SUSPEITA_MS
                || TOKEN_VALIDADE_MS <= 0 || R <= 0 || W_MIN <= 0 || W_MIN > R
                || ACK_TIMEOUT_MS <= 0 || MAX_RONDAS <= 0 || MARGEM_BYTES < 0
                || !Double.isFinite(ALFA) || ALFA < 0
                || BACKOFF_MIN_MS <= 0 || BACKOFF_MAX_MS < BACKOFF_MIN_MS) {
            throw new IllegalArgumentException("Parâmetros tpf.* inválidos");
        }
    }

    public static int ackNecessarios() {
        return Math.max(W_MIN, R / 2 + 1);
    }
}
