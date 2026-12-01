package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class Catalog {
    private final Path ficheiro;
    private final Map<String, EntradaCatalogo> entradas = new LinkedHashMap<>();

    public Catalog(Path ficheiro) throws IOException {
        this.ficheiro = ficheiro;
        if (Files.exists(ficheiro)) {
            for (String line : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
                if (line.isBlank()) continue;
                String[] p = line.split(";", -1);
                if (p.length != 6) throw new IOException("Linha inválida em catalogo.txt");
                List<String> replicas = p[4].isEmpty() ? List.of() : List.of(p[4].split(","));
                entradas.put(p[0], new EntradaCatalogo(p[0], Long.parseLong(p[1]),
                        Long.parseLong(p[2]), Long.parseLong(p[3]), replicas, p[5]));
            }
        }
    }

    public synchronized void adicionar(EntradaCatalogo entrada) throws IOException {
        if (entradas.containsKey(entrada.chunkId())) return;
        entradas.put(entrada.chunkId(), entrada);
        try { gravarAtomico(); }
        catch (IOException e) {
            entradas.remove(entrada.chunkId());
            throw e;
        }
    }

    public synchronized boolean confirmar(String chunkId, String replicaId, int total) throws IOException {
        EntradaCatalogo atual = entradas.get(chunkId);
        if (atual == null) return false;
        if (atual.replicas().contains(replicaId)) return true;
        List<String> replicas = new ArrayList<>(atual.replicas());
        replicas.add(replicaId);
        String estado = replicas.size() >= Wire.ackNecessarios() ? "DURAVEL" : "SELADO";
        entradas.put(chunkId, new EntradaCatalogo(chunkId, atual.lsnDe(), atual.lsnAte(),
                atual.tamanho(), replicas, estado));
        try { gravarAtomico(); }
        catch (IOException e) {
            entradas.put(chunkId, atual);
            throw e;
        }
        return true;
    }

    public synchronized EntradaCatalogo obter(String chunkId) { return entradas.get(chunkId); }
    public synchronized List<EntradaCatalogo> entradas() { return List.copyOf(entradas.values()); }
    public synchronized List<String> copias(String chunkId) {
        EntradaCatalogo entrada = entradas.get(chunkId);
        return entrada == null ? List.of() : entrada.replicas();
    }
    public synchronized long contarEstado(String estado) {
        return entradas.values().stream().filter(e -> e.estado().equals(estado)).count();
    }
    public synchronized long contarSubreplicados() {
        return entradas.values().stream().filter(e -> e.replicas().size() < Wire.R).count();
    }
    public synchronized long contarCopias(String replicaId) {
        return entradas.values().stream().filter(e -> e.replicas().contains(replicaId)).count();
    }

    public synchronized void gravarAtomico() throws IOException {
        Files.createDirectories(ficheiro.toAbsolutePath().getParent());
        Path temporario = Files.createTempFile(ficheiro.toAbsolutePath().getParent(), "catalogo-", ".tmp");
        try {
            Files.write(temporario, entradas.values().stream().map(EntradaCatalogo::linha).toList(),
                    StandardCharsets.UTF_8);
            Files.move(temporario, ficheiro, StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temporario);
        }
    }
}
