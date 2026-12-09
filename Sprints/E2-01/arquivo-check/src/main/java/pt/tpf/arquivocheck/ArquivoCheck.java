package pt.tpf.arquivocheck;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.text.Normalizer;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Stream;

public final class ArquivoCheck {
    private static final Pattern CHUNK_ID = Pattern.compile("[0-9a-fA-F]{64}");
    private static final Set<String> SENSITIVE_NAMES =
            Set.of("master.key", "catalogo.txt", "registos.log");

    private ArquivoCheck() {
    }

    public static void main(String[] args) {
        int status = run(args, System.out, System.err);
        if (status != 0) System.exit(status);
    }

    static int run(String[] args, java.io.PrintStream out, java.io.PrintStream err) {
        if (args.length < 2) {
            err.println("Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
            return 2;
        }

        try {
            Path leaderPath = Path.of(args[0]).toAbsolutePath().normalize();
            if (!Files.isDirectory(leaderPath)) {
                err.println("ERRO: pasta do líder inexistente ou inválida: " + leaderPath);
                return 2;
            }

            Path failurePath = null;
            int replicaEnd = args.length;
            if (args.length >= 3 && looksLikeFailureFile(args[args.length - 1])) {
                failurePath = Path.of(args[args.length - 1]).toAbsolutePath().normalize();
                replicaEnd--;
                if (!Files.isRegularFile(failurePath)) {
                    err.println("ERRO: ficheiro de falhas inexistente: " + failurePath);
                    return 2;
                }
            }
            List<Replica> replicas = new ArrayList<>();
            for (int i = 1; i < replicaEnd; i++) {
                Path path = Path.of(args[i]).toAbsolutePath().normalize();
                if (!Files.isDirectory(path)) {
                    err.println("ERRO: pasta de réplica inexistente ou inválida: " + path);
                    return 2;
                }
                replicas.add(readReplica(path));
            }

            Analysis analysis = analyze(leaderPath, replicas, failurePath);
            printReport(analysis, out);
            return 0;
        } catch (IOException | RuntimeException e) {
            err.println("ERRO: " + e.getMessage());
            return 1;
        }
    }

    private static boolean looksLikeFailureFile(String argument) {
        String lower = argument.toLowerCase(Locale.ROOT);
        return lower.endsWith(".txt") || Files.isRegularFile(Path.of(argument));
    }

    private static Analysis analyze(Path leaderPath, List<Replica> replicas, Path failurePath)
            throws IOException {
        Path catalogPath = leaderPath.resolve("catalogo.txt");
        Catalog catalog = Files.isRegularFile(catalogPath)
                ? readCatalog(catalogPath) : new Catalog(Map.of(), 0, false);

        List<Event> leaderEvents = readEvents(leaderPath.resolve("eventos-lider.txt"));
        Path sealedPath = leaderPath.resolve("selados");
        Integrity leaderIntegrity = Files.isDirectory(sealedPath)
                ? inspectFiles(sealedPath) : Integrity.empty();
        int leaderCatalogMissingFiles = 0;
        if (catalog.available) {
            for (String id : catalog.entries.keySet()) {
                if (!leaderIntegrity.binIds.contains(id)) leaderCatalogMissingFiles++;
            }
        }

        List<Failure> failures = failurePath == null ? null : readFailures(failurePath);
        int malformedFailureLines = failurePath == null
                ? 0 : countMalformedFailures(failurePath);
        int malformedEventLines = leaderEvents.stream().mapToInt(Event::malformed).sum()
                + replicas.stream().mapToInt(r -> r.malformedEvents).sum();
        int malformedRecordLines = Files.isRegularFile(leaderPath.resolve("registos.log"))
                ? countMalformedRecords(leaderPath.resolve("registos.log")) : 0;

        List<String> plaintexts = Files.isRegularFile(leaderPath.resolve("registos.log"))
                ? readPlaintextStrings(leaderPath.resolve("registos.log")) : List.of();
        int plaintextMatches = 0;
        Set<String> matchedValues = new HashSet<>();
        boolean recordsAvailable = Files.isRegularFile(leaderPath.resolve("registos.log"));
        if (recordsAvailable) {
            for (Replica replica : replicas) {
                for (Path dataFile : replica.dataFiles) {
                    byte[] content = Files.readAllBytes(dataFile);
                    for (String value : plaintexts) {
                        if (!value.isEmpty() && contains(content, value.getBytes(StandardCharsets.UTF_8))) {
                            plaintextMatches++;
                            matchedValues.add(value);
                        }
                    }
                }
            }
        }

        return new Analysis(leaderPath, catalog, leaderEvents, replicas, leaderIntegrity,
                leaderCatalogMissingFiles, failures, malformedFailureLines,
                malformedEventLines, malformedRecordLines, plaintexts.size(), plaintextMatches, matchedValues,
                recordsAvailable);
    }

    private static Catalog readCatalog(Path path) throws IOException {
        Map<String, CatalogEntry> entries = new LinkedHashMap<>();
        int malformed = 0;
        for (String line : Files.readAllLines(path, StandardCharsets.UTF_8)) {
            if (line.isBlank()) continue;
            String[] fields = line.split(";", -1);
            if (fields.length != 6 || fields[0].isBlank()) {
                malformed++;
                continue;
            }
            try {
                long from = Long.parseLong(fields[1]);
                long to = Long.parseLong(fields[2]);
                long size = Long.parseLong(fields[3]);
                List<String> ids = fields[4].isBlank()
                        ? List.of() : List.of(fields[4].split(",", -1));
                if (from < 0 || to < from || size < 0 || ids.stream().anyMatch(String::isBlank)) {
                    malformed++;
                    continue;
                }
                entries.put(fields[0], new CatalogEntry(fields[0], from, to, size, ids, fields[5]));
            } catch (NumberFormatException e) {
                malformed++;
            }
        }
        return new Catalog(entries, malformed, true);
    }

    private static List<Event> readEvents(Path path) throws IOException {
        if (!Files.isRegularFile(path)) return List.of();
        List<Event> events = new ArrayList<>();
        for (String line : Files.readAllLines(path, StandardCharsets.UTF_8)) {
            if (line.isBlank()) continue;
            int separator = line.indexOf(';');
            if (separator <= 0) {
                events.add(new Event(-1, line, 1));
                continue;
            }
            try {
                events.add(new Event(Long.parseLong(line.substring(0, separator)),
                        line.substring(separator + 1), 0));
            } catch (NumberFormatException e) {
                events.add(new Event(-1, line.substring(separator + 1), 1));
            }
        }
        return events;
    }

    private static Replica readReplica(Path suppliedPath) throws IOException {
        Path dataPath = chooseDataPath(suppliedPath);
        List<Path> dataFiles = new ArrayList<>();
        try (Stream<Path> children = Files.list(dataPath)) {
            children.filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().endsWith(".bin")
                            || p.getFileName().toString().endsWith(".hdr"))
                    .forEach(dataFiles::add);
        }
        dataFiles.sort(Comparator.comparing(Path::toString));
        Integrity integrity = inspectFiles(dataPath);

        Path eventsPath = findReplicaEvents(suppliedPath, dataPath);
        List<Event> events = eventsPath == null ? List.of() : readEvents(eventsPath);
        String id = inferReplicaId(suppliedPath, dataPath, eventsPath);
        Long quota = readQuota(suppliedPath, dataPath);
        long bytes = integrity.totalBytes;
        Set<String> sensitive = findSensitiveFiles(suppliedPath, dataPath);
        return new Replica(suppliedPath, dataPath, id, integrity, quota, bytes,
                dataFiles, events, events.stream().mapToInt(Event::malformed).sum(), sensitive);
    }

    private static Path chooseDataPath(Path suppliedPath) throws IOException {
        if (containsChunkFiles(suppliedPath)) return suppliedPath;
        try (Stream<Path> children = Files.list(suppliedPath)) {
            List<Path> candidates = children.filter(Files::isDirectory)
                    .filter(p -> p.getFileName().toString().startsWith("dados-"))
                    .filter(ArquivoCheck::containsChunkFiles)
                    .toList();
            if (!candidates.isEmpty()) return candidates.get(0);
        }
        return suppliedPath;
    }

    private static boolean containsChunkFiles(Path path) {
        try (Stream<Path> children = Files.list(path)) {
            return children.anyMatch(p -> Files.isRegularFile(p)
                    && (p.getFileName().toString().endsWith(".bin")
                    || p.getFileName().toString().endsWith(".hdr")));
        } catch (IOException e) {
            return false;
        }
    }

    private static Path findReplicaEvents(Path suppliedPath, Path dataPath) throws IOException {
        for (Path parent : suppliedPath.equals(dataPath)
                ? List.of(suppliedPath) : List.of(suppliedPath, dataPath)) {
            try (Stream<Path> files = Files.list(parent)) {
                Path candidate = files.filter(Files::isRegularFile)
                        .filter(p -> p.getFileName().toString().startsWith("eventos-")
                                && p.getFileName().toString().endsWith(".txt"))
                        .sorted().findFirst().orElse(null);
                if (candidate != null) return candidate;
            }
        }
        return null;
    }

    private static String inferReplicaId(Path suppliedPath, Path dataPath, Path eventsPath) {
        if (eventsPath != null) {
            String name = eventsPath.getFileName().toString();
            return name.substring("eventos-".length(), name.length() - ".txt".length());
        }
        String name = dataPath.equals(suppliedPath)
                ? suppliedPath.getFileName().toString() : dataPath.getFileName().toString();
        if (name.startsWith("dados-")) name = name.substring("dados-".length());
        return name;
    }

    private static Long readQuota(Path suppliedPath, Path dataPath) throws IOException {
        for (Path parent : suppliedPath.equals(dataPath)
                ? List.of(suppliedPath) : List.of(suppliedPath, dataPath)) {
            for (String fileName : List.of("quota.txt", "quotaBytes.txt")) {
                Path path = parent.resolve(fileName);
                if (!Files.isRegularFile(path)) continue;
                String value = Files.readString(path, StandardCharsets.UTF_8).trim();
                if (value.contains("=")) value = value.substring(value.indexOf('=') + 1).trim();
                try {
                    long quota = Long.parseLong(value);
                    return quota >= 0 ? quota : null;
                } catch (NumberFormatException ignored) {
                    return null;
                }
            }
        }
        return null;
    }

    private static Set<String> findSensitiveFiles(Path suppliedPath, Path dataPath) {
        Set<String> found = new HashSet<>();
        for (Path parent : suppliedPath.equals(dataPath)
                ? List.of(suppliedPath) : List.of(suppliedPath, dataPath)) {
            for (String name : SENSITIVE_NAMES) {
                if (Files.exists(parent.resolve(name))) found.add(name);
            }
        }
        return found;
    }

    private static Integrity inspectFiles(Path directory) throws IOException {
        Map<String, Path> bins = new HashMap<>();
        Set<String> headers = new HashSet<>();
        long bytes = 0;
        try (Stream<Path> children = Files.list(directory)) {
            for (Path path : children.filter(Files::isRegularFile).toList()) {
                String name = path.getFileName().toString();
                if (name.endsWith(".bin")) {
                    String id = name.substring(0, name.length() - 4);
                    bins.put(id, path);
                    bytes += Files.size(path);
                } else if (name.endsWith(".hdr")) {
                    headers.add(name.substring(0, name.length() - 4));
                }
            }
        }

        int validHashes = 0;
        int invalidHashes = 0;
        int validHeaders = 0;
        int invalidHeaders = 0;
        int missingHeaders = 0;
        int orphanHeaders = 0;
        for (Map.Entry<String, Path> entry : bins.entrySet()) {
            String id = entry.getKey();
            if (!CHUNK_ID.matcher(id).matches() || !sha256(entry.getValue()).equalsIgnoreCase(id)) {
                invalidHashes++;
            } else {
                validHashes++;
            }
            if (!headers.contains(id)) {
                missingHeaders++;
            } else if (validHeader(directory.resolve(id + ".hdr"))) {
                validHeaders++;
            } else {
                invalidHeaders++;
            }
        }
        for (String id : headers) {
            if (!bins.containsKey(id)) orphanHeaders++;
        }
        return new Integrity(bins.size(), validHashes, invalidHashes, validHeaders,
                invalidHeaders, missingHeaders, orphanHeaders, bytes, bins.keySet());
    }

    private static boolean validHeader(Path path) throws IOException {
        String[] parts = Files.readString(path, StandardCharsets.UTF_8).trim().split(";", -1);
        if (parts.length != 3) return false;
        try {
            Integer.parseInt(parts[0]);
            byte[] salt = Base64.getDecoder().decode(parts[1]);
            byte[] nonce = Base64.getDecoder().decode(parts[2]);
            return salt.length == 32 && nonce.length == 12;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    private static String sha256(Path path) throws IOException {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(path));
            return java.util.HexFormat.of().formatHex(digest);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 indisponível", e);
        }
    }

    private static List<Failure> readFailures(Path path) throws IOException {
        List<Failure> failures = new ArrayList<>();
        for (String line : Files.readAllLines(path, StandardCharsets.UTF_8)) {
            String trimmed = line.trim();
            if (trimmed.isEmpty() || trimmed.startsWith("#")) continue;
            String[] fields = trimmed.split(";", -1);
            if (fields.length != 2 || fields[0].isBlank()) continue;
            try {
                long instant = Long.parseLong(fields[1].trim());
                if (instant >= 0) failures.add(new Failure(fields[0].trim(), instant));
            } catch (NumberFormatException ignored) {
                // The separate malformed-line count reports ignored entries.
            }
        }
        return failures;
    }

    private static int countMalformedFailures(Path path) throws IOException {
        int malformed = 0;
        for (String line : Files.readAllLines(path, StandardCharsets.UTF_8)) {
            String trimmed = line.trim();
            if (trimmed.isEmpty() || trimmed.startsWith("#")) continue;
            String[] fields = trimmed.split(";", -1);
            try {
                if (fields.length != 2 || fields[0].isBlank()
                        || Long.parseLong(fields[1].trim()) < 0) malformed++;
            } catch (NumberFormatException e) {
                malformed++;
            }
        }
        return malformed;
    }

    private static List<String> readPlaintextStrings(Path path) throws IOException {
        List<String> values = new ArrayList<>();
        for (String line : Files.readAllLines(path, StandardCharsets.UTF_8)) {
            if (line.isBlank()) continue;
            String[] fields = line.split(";", -1);
            if (fields.length != 5) continue;
            for (int i = 2; i < fields.length; i++) {
                try {
                    values.add(new String(Base64.getDecoder().decode(fields[i]), StandardCharsets.UTF_8));
                } catch (IllegalArgumentException ignored) {
                    // Invalid Base64 rows are omitted from this plaintext scan.
                }
            }
        }
        return values;
    }

    private static int countMalformedRecords(Path path) throws IOException {
        int malformed = 0;
        for (String line : Files.readAllLines(path, StandardCharsets.UTF_8)) {
            if (line.isBlank()) continue;
            String[] fields = line.split(";", -1);
            if (fields.length != 5) {
                malformed++;
                continue;
            }
            try {
                Long.parseLong(fields[0]);
                Long.parseLong(fields[1]);
                for (int i = 2; i < fields.length; i++) Base64.getDecoder().decode(fields[i]);
            } catch (IllegalArgumentException e) {
                malformed++;
            }
        }
        return malformed;
    }

    private static boolean contains(byte[] haystack, byte[] needle) {
        if (needle.length == 0 || needle.length > haystack.length) return false;
        outer:
        for (int i = 0; i <= haystack.length - needle.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) continue outer;
            }
            return true;
        }
        return false;
    }

    private static String normalize(String value) {
        return Normalizer.normalize(value, Normalizer.Form.NFD)
                .replaceAll("\\p{M}", "").toUpperCase(Locale.ROOT);
    }

    private static void printReport(Analysis a, java.io.PrintStream out) {
        out.println("ArquivoCheck");
        out.println("Líder: " + a.leaderPath);

        out.println();
        out.println("Durabilidade");
        if (!a.catalog.available) {
            out.println("  Catálogo indisponível; durabilidade por estado não calculável.");
        } else {
            long durable = a.catalog.entries.values().stream()
                    .filter(e -> e.state.equalsIgnoreCase("DURAVEL")).count();
            long sealed = a.catalog.entries.values().stream()
                    .filter(e -> e.state.equalsIgnoreCase("SELADO")).count();
            out.printf("  Entradas no catálogo: %d; DURAVEL: %d; SELADO: %d; outros estados: %d%n",
                    a.catalog.entries.size(), durable, sealed,
                    a.catalog.entries.size() - durable - sealed);
            out.println("  R/W_MIN não são persistidos nos ficheiros: o quórum configurado não é inferido.");
            out.println("  Durabilidade histórica por instante de falha: não calculável; o catálogo só guarda cópias atuais.");
            if (a.catalog.malformedLines > 0) {
                out.println("  Linhas de catálogo inválidas ignoradas: " + a.catalog.malformedLines);
            }
        }

        out.println();
        out.println("Replicação final");
        if (a.replicas.isEmpty()) out.println("  Sem pastas de réplica analisadas.");
        for (Replica replica : a.replicas) {
            long claimed = a.catalog.available
                    ? a.catalog.entries.values().stream().filter(e -> e.replicas.contains(replica.id)).count()
                    : 0;
            long presentClaims = a.catalog.available
                    ? a.catalog.entries.values().stream()
                    .filter(e -> e.replicas.contains(replica.id)
                            && replica.integrity.binIds.contains(e.chunkId)).count()
                    : 0;
            out.printf("  %s: %d chunks locais; %d cópias listadas no catálogo presentes localmente",
                    replica.id, replica.integrity.binCount, presentClaims);
            if (a.catalog.available) out.printf(" / %d listadas", claimed);
            out.println(".");
        }
        if (a.catalog.available) {
            long found = a.catalog.entries.keySet().stream()
                    .filter(id -> a.replicas.stream().anyMatch(r -> r.integrity.binIds.contains(id))).count();
            out.printf("  Chunks do catálogo encontrados em pelo menos uma pasta fornecida: %d / %d.%n",
                    found, a.catalog.entries.size());
            out.printf("  Chunks catalogados sem ficheiro selado do líder: %d.%n",
                    a.leaderCatalogMissingFiles);
        } else {
            out.println("  Catálogo ausente; correspondência de cópias e totais catalogados indisponíveis.");
        }

        out.println();
        out.println("Ocupação");
        for (Replica replica : a.replicas) {
            out.printf("  %s: %d bytes em .bin", replica.id, replica.bytes);
            if (replica.quota == null) {
                out.println("; quota indisponível, percentagem não calculável.");
            } else if (replica.quota == 0) {
                out.printf(" / %d bytes; 0%% (quota zero).%n", replica.quota);
            } else {
                double percent = 100.0 * replica.bytes / replica.quota;
                out.printf(" / %d bytes; %.2f%%.%n", replica.quota, percent);
            }
        }

        out.println();
        out.println("Reparações");
        long repairEvents = java.util.stream.Stream.concat(a.leaderEvents.stream(),
                        a.replicaEvents().stream())
                .filter(e -> {
                    String normalized = normalize(e.body);
                    return normalized.contains("REPAR") || normalized.contains("RECUPER")
                            || normalized.contains("REPAIR") || normalized.contains("RESTORE");
                }).count();
        out.printf("  Eventos de reparação/recuperação encontrados: %d.%n", repairEvents);
        if (repairEvents == 0) {
            out.println("  Os ficheiros não registam reparações; ausência de eventos não prova ausência de reparações.");
        }
        if (a.failures == null) {
            out.println("  Ficheiro de falhas: não fornecido.");
        } else {
            out.printf("  Falhas fornecidas: %d; linhas inválidas ignoradas: %d.%n",
                    a.failures.size(), a.malformedFailureLines);
            for (Failure failure : a.failures) {
                out.printf("    %s; instante=%d ms (não há evento de falha/recuperação correlacionável).%n",
                        failure.replica, failure.instant);
            }
        }

        out.println();
        out.println("Zero-knowledge");
        if (!a.recordsAvailable) {
            out.println("  registos.log indisponível; não foi possível procurar os campos em claro.");
        } else {
            out.printf("  Campos em claro descodificados: %d; ocorrências encontradas nos .bin/.hdr fornecidos: %d.%n",
                    a.plaintextValues, a.plaintextMatches);
            if (a.plaintextMatches == 0) {
                out.println("  Nenhuma correspondência literal encontrada.");
            } else {
                out.printf("  Valores distintos com correspondência: %d.%n", a.matchedValues.size());
            }
            Set<String> sensitive = new HashSet<>();
            a.replicas.forEach(r -> sensitive.addAll(r.sensitiveFiles));
            out.println("  Ficheiros sensíveis detetados nas pastas de réplica: "
                    + (sensitive.isEmpty() ? "nenhum" : String.join(", ", sensitive)) + ".");
            out.println("  Inspeção local de ficheiros; não constitui prova criptográfica do protocolo.");
        }

        out.println();
        out.println("Integridade");
        printIntegrity("Líder/selados", a.leaderIntegrity, out);
        for (Replica replica : a.replicas) {
            printIntegrity(replica.id, replica.integrity, out);
        }
        out.printf("  Linhas de eventos malformadas: %d.%n", a.malformedEventLines);
        if (a.catalog.available) {
            out.printf("  Linhas de catálogo inválidas ignoradas: %d.%n", a.catalog.malformedLines);
        } else {
            out.println("  Catálogo ausente; integridade cruzada com o catálogo não calculável.");
        }
        if (a.recordsAvailable) {
            out.printf("  Linhas de registos.log inválidas: %d.%n", a.malformedRecordLines);
        } else {
            out.println("  registos.log ausente; integridade dos registos não calculável.");
        }
    }

    private static void printIntegrity(String label, Integrity integrity, java.io.PrintStream out) {
        out.printf("  %s: .bin=%d; SHA-256 válido=%d; hash/nome inválido=%d; cabeçalho válido=%d; "
                        + "inválido=%d; ausente=%d; .hdr sem .bin=%d.%n",
                label, integrity.binCount, integrity.validHashes, integrity.invalidHashes,
                integrity.validHeaders, integrity.invalidHeaders, integrity.missingHeaders,
                integrity.orphanHeaders);
    }

    private record CatalogEntry(String chunkId, long from, long to, long size,
                                List<String> replicas, String state) {
    }

    private record Catalog(Map<String, CatalogEntry> entries, int malformedLines,
                           boolean available) {
    }

    private record Event(long instant, String body, int malformed) {
    }

    private record Failure(String replica, long instant) {
    }

    private record Integrity(int binCount, int validHashes, int invalidHashes, int validHeaders,
                             int invalidHeaders, int missingHeaders, int orphanHeaders,
                             long totalBytes, Set<String> binIds) {
        static Integrity empty() {
            return new Integrity(0, 0, 0, 0, 0, 0, 0, 0, Set.of());
        }
    }

    private record Replica(Path suppliedPath, Path dataPath, String id, Integrity integrity,
                           Long quota, long bytes, List<Path> dataFiles, List<Event> events,
                           int malformedEvents, Set<String> sensitiveFiles) {
    }

    private record Analysis(Path leaderPath, Catalog catalog, List<Event> leaderEvents,
                            List<Replica> replicas, Integrity leaderIntegrity,
                            int leaderCatalogMissingFiles, List<Failure> failures,
                            int malformedFailureLines, int malformedEventLines,
                            int malformedRecordLines,
                            int plaintextValues, int plaintextMatches, Set<String> matchedValues,
                            boolean recordsAvailable) {
        private List<Event> replicaEvents() {
            return replicas.stream().flatMap(r -> r.events.stream()).toList();
        }
    }
}
