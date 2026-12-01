package tpf;

public record ChunkSelado(String chunkId, long lsnDe, long lsnAte, byte[] ciphertext,
                          String header) {
    public long tamanho() { return ciphertext.length; }
}
