package tpf;

import java.util.List;

final class FalhasTeste {
    private FalhasTeste() {}

    static boolean ativa(int numero) {
        if (numero < 1 || numero > 6) throw new IllegalArgumentException("Falha inválida");
        return Boolean.getBoolean("tpf.falha" + numero);
    }

    static List<String> copiasContabilizadas(List<String> copias, ReplicaRegistry registry) {
        if (!ativa(4)) return copias;
        return copias.stream()
                .filter(id -> registry.estado(id) == ReplicaRegistry.Estado.VIVA)
                .toList();
    }
}
