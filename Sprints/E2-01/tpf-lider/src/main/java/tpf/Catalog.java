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
import java.util.Set;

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

    public synchronized boolean adicionarReplica(String chunkId, String replica) throws IOException {
        EntradaCatalogo atual = entradas.get(chunkId);
        if (atual == null || atual.replicas().contains(replica)) return false;
        List<String> replicas = new ArrayList<>(atual.replicas());
        replicas.add(replica);
        substituir(atual, new EntradaCatalogo(chunkId, atual.lsnDe(), atual.lsnAte(),
                atual.tamanho(), replicas, estado(replicas.size())));
        return true;
    }

    public synchronized boolean removerReplica(String chunkId, String replica) throws IOException {
        EntradaCatalogo atual = entradas.get(chunkId);
        if (atual == null || !atual.replicas().contains(replica)) return false;
        List<String> replicas = new ArrayList<>(atual.replicas());
        replicas.remove(replica);
        substituir(atual, new EntradaCatalogo(chunkId, atual.lsnDe(), atual.lsnAte(),
                atual.tamanho(), replicas, estado(replicas.size())));
        return true;
    }

    public synchronized List<EntradaCatalogo> chunksEntre(long lsnDe, long lsnAte) {
        return entradas.values().stream().filter(e -> e.lsnAte() >= lsnDe && e.lsnDe() <= lsnAte)
                .toList();
    }

    public synchronized List<String> copiasNaoMortas(String chunkId, ReplicaRegistry registry) {
        Set<String> vivas = registry.snapshots().stream()
                .filter(r -> r.estado() != ReplicaRegistry.Estado.MORTA)
                .map(ReplicaRegistry.Snapshot::id).collect(java.util.stream.Collectors.toSet());
        return copias(chunkId).stream().filter(vivas::contains).toList();
    }

    public synchronized byte[] paraManifesto() {
        return entradas.values().stream().map(EntradaCatalogo::linha)
                .collect(java.util.stream.Collectors.joining("\n")).getBytes(StandardCharsets.UTF_8);
    }

    public synchronized void deManifesto(byte[] manifesto) throws IOException {
        Map<String, EntradaCatalogo> anteriores = new LinkedHashMap<>(entradas);
        entradas.clear();
        try {
            String texto = new String(manifesto, StandardCharsets.UTF_8);
            for (String line : texto.split("\\R")) {
                if (line.isBlank()) continue;
                String[] p = line.split(";", -1);
                if (p.length != 6) throw new IOException("Linha inválida no manifesto");
                List<String> replicas = p[4].isEmpty() ? List.of() : List.of(p[4].split(",", -1));
                EntradaCatalogo entrada = new EntradaCatalogo(p[0], Long.parseLong(p[1]),
                        Long.parseLong(p[2]), Long.parseLong(p[3]), replicas, p[5]);
                if (entradas.putIfAbsent(entrada.chunkId(), entrada) != null)
                    throw new IOException("Chunk duplicado no manifesto");
            }
        } catch (RuntimeException | IOException e) {
            entradas.clear();
            entradas.putAll(anteriores);
            if (e instanceof IOException io) throw io;
            throw new IOException("Manifesto inválido", e);
        }
    }

    public synchronized int contarComCopias(int minimoInclusivo, int maximoExclusivo) {
        return (int) entradas.values().stream().filter(e -> e.replicas().size() >= minimoInclusivo
                && e.replicas().size() < maximoExclusivo).count();
    }

    public synchronized void substituirTudo(List<EntradaCatalogo> novas) throws IOException {
        Map<String, EntradaCatalogo> anteriores = new LinkedHashMap<>(entradas);
        entradas.clear();
        novas.forEach(e -> entradas.put(e.chunkId(), e));
        try { gravarAtomico(); }
        catch (IOException e) {
            entradas.clear();
            entradas.putAll(anteriores);
            throw e;
        }
    }

    public synchronized void recalcularEstados() throws IOException {
        List<EntradaCatalogo> recalculadas = entradas.values().stream().map(entry ->
                new EntradaCatalogo(entry.chunkId(), entry.lsnDe(), entry.lsnAte(),
                        entry.tamanho(), entry.replicas(), estado(entry.replicas().size())))
                .toList();
        substituirTudo(recalculadas);
    }

    private void substituir(EntradaCatalogo anterior, EntradaCatalogo nova) throws IOException {
        entradas.put(nova.chunkId(), nova);
        try { gravarAtomico(); }
        catch (IOException e) {
            entradas.put(anterior.chunkId(), anterior);
            throw e;
        }
    }

    private String estado(int copias) {
        return copias >= Wire.ackNecessarios() ? "DURAVEL" : "SELADO";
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
