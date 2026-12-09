package tpf;

import java.util.List;

public record EntradaCatalogo(String chunkId, long lsnDe, long lsnAte, long tamanho,
                              List<String> replicas, String estado) {
    public EntradaCatalogo {
        replicas = List.copyOf(replicas);
    }

    public String linha() {
        return chunkId + ";" + lsnDe + ";" + lsnAte + ";" + tamanho + ";"
                + String.join(",", replicas) + ";" + estado;
    }
}
