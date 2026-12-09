package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.ArrayList;

import static org.junit.jupiter.api.Assertions.*;

class ReplicationTest {
    @TempDir Path temp;

    @Test
    void colocacaoEDeterministicaEPonderadaPeloEspaco() {
        List<Placement.Replica> replicas = List.of(
                new Placement.Replica("r1", 8_000_000),
                new Placement.Replica("r2", 2_000_000),
                new Placement.Replica("r3", 4_000_000),
                new Placement.Replica("r4", 6_000_000));
        List<String> primeira = Placement.choose("a".repeat(64), 1000, 3, replicas, Set.of());
        assertEquals(primeira, Placement.choose("a".repeat(64), 1000, 3, replicas, Set.of()));
        assertEquals(3, primeira.size());
        if (Wire.ALFA == 1.0) {
            long[] firstChoice = new long[4];
            for (int i = 0; i < 10_000; i++) {
                String chosen = Placement.choose("chunk-" + i, 1000, 1, replicas, Set.of()).get(0);
                firstChoice[replicas.indexOf(replicas.stream()
                        .filter(r -> r.id().equals(chosen)).findFirst().orElseThrow())]++;
            }
            assertTrue(firstChoice[0] > 3500 && firstChoice[0] < 4500);
            assertTrue(firstChoice[1] > 500 && firstChoice[1] < 1500);
        }
    }

    @Test
    void escolhaRespeitaMargemEExclusoes() {
        List<String> escolhidas = Placement.choose("chunk", 100, 4, List.of(
                new Placement.Replica("adequada", 100 + Wire.MARGEM_BYTES),
                new Placement.Replica("sem-margem", 99 + Wire.MARGEM_BYTES)),
                Set.of("adequada"));
        assertTrue(escolhidas.isEmpty());
    }

    @Test
    void reservasAtomicasImpedemSobrecolocacaoEEstadosMudam() {
        ReplicaRegistry registry = new ReplicaRegistry(ignored -> {});
        registry.onHeartbeat("r1", 0, 150_000);
        registry.onHeartbeat("r2", 0, 150_000);
        long chunkSize = 80_000;
        List<String> first = registry.reserveAndChoose("first", chunkSize, 1, Set.of());
        List<String> second = registry.reserveAndChoose("second", chunkSize, 1, Set.of());
        assertEquals(1, first.size());
        assertEquals(1, second.size());
        assertTrue(registry.reserveAndChoose("third", chunkSize, 1, Set.of()).isEmpty());
        registry.confirmarReserva(first.get(0), chunkSize);
        assertTrue(registry.snapshots().stream().anyMatch(s ->
                s.id().equals(first.get(0)) && s.usados() == chunkSize && s.reservados() == 0));
        registry.atualizarEstados(System.currentTimeMillis() + Wire.MORTA_MS + 1);
        assertTrue(registry.snapshots().stream().allMatch(s -> s.estado() == ReplicaRegistry.Estado.MORTA));
    }

    @Test
    void falha1DesativaReservaDeCapacidade() {
        ReplicaRegistry registry = new ReplicaRegistry(ignored -> {});
        registry.onHeartbeat("r1", 0, 150_000);
        System.setProperty("tpf.falha1", "true");
        try {
            assertEquals(List.of("r1"),
                    registry.reserveAndChoose("mesmo-chunk", 60_000, 1, Set.of()));
            assertEquals(List.of("r1"),
                    registry.reserveAndChoose("mesmo-chunk", 60_000, 1, Set.of()));
            assertEquals(0, registry.snapshots().get(0).reservados());
        } finally {
            System.clearProperty("tpf.falha1");
        }
    }

    @Test
    void falha4IgnoraReplicaSuspeitaNaContagem() {
        ReplicaRegistry registry = new ReplicaRegistry(ignored -> {});
        registry.onHeartbeat("r1", 0, 100_000);
        registry.atualizarEstados(System.currentTimeMillis() + Wire.SUSPEITA_MS);
        try {
            assertEquals(ReplicaRegistry.Estado.SUSPEITA, registry.estado("r1"));
            assertEquals(List.of("r1"), FalhasTeste.copiasContabilizadas(
                    List.of("r1"), registry));
            System.setProperty("tpf.falha4", "true");
            assertTrue(FalhasTeste.copiasContabilizadas(List.of("r1"), registry).isEmpty());
        } finally {
            System.clearProperty("tpf.falha4");
        }
    }

    @Test
    void heartbeatAtrasadoNaoReverteContabilidadeDoAck() {
        ReplicaRegistry registry = new ReplicaRegistry(ignored -> {});
        registry.onHeartbeat("r1", 80_000, 200_000);

        assertEquals(List.of("r1"), registry.reserveAndChoose("chunk", 1_000, 1, Set.of()));
        registry.confirmarReserva("r1", 1_000);
        registry.onHeartbeat("r1", 80_000, 200_000);

        assertEquals(81_000, registry.snapshots().get(0).usados());
        assertThrows(IllegalArgumentException.class,
                () -> registry.onHeartbeat("r1", 200_001, 200_000));
    }

    @Test
    void heartbeatRefleteReducaoDepoisDeApagarUmaCopia() {
        ReplicaRegistry registry = new ReplicaRegistry(ignored -> {});
        registry.onHeartbeat("r1", 80_000, 200_000);
        registry.reduzirUsados("r1", 10_000);
        registry.onHeartbeat("r1", 70_000, 200_000);

        assertEquals(70_000, registry.snapshots().get(0).usados());
    }

    @Test
    void catalogoPersisteCopiasEEstadoDuravel() throws Exception {
        Catalog catalog = new Catalog(temp.resolve("catalogo.txt"));
        catalog.adicionar(new EntradaCatalogo("c".repeat(64), 1, 2, 4096, List.of(), "SELADO"));
        assertTrue(catalog.confirmar("c".repeat(64), "r1", Wire.R));
        assertTrue(catalog.confirmar("c".repeat(64), "r2", Wire.R));
        assertEquals("DURAVEL", catalog.obter("c".repeat(64)).estado());
        Catalog loaded = new Catalog(temp.resolve("catalogo.txt"));
        assertEquals(List.of("r1", "r2"), loaded.copias("c".repeat(64)));
        assertEquals(1, loaded.contarSubreplicados());
        assertEquals(1, loaded.contarCopias("r1"));
    }

    @Test
    void manifestoSerializaCatalogoEAtualizaCopias() throws Exception {
        Catalog original = new Catalog(temp.resolve("catalogo-original.txt"));
        String chunkId = "d".repeat(64);
        original.adicionar(new EntradaCatalogo(chunkId, 10, 12, 4096, List.of(), "SELADO"));
        original.adicionarReplica(chunkId, "r1");
        original.adicionarReplica(chunkId, "r2");

        Catalog restored = new Catalog(temp.resolve("catalogo-restaurado.txt"));
        restored.deManifesto(original.paraManifesto());
        assertEquals(original.entradas(), restored.entradas());
        assertTrue(restored.removerReplica(chunkId, "r2"));
        assertEquals("SELADO", restored.obter(chunkId).estado());
        assertTrue(restored.adicionarReplica(chunkId, "r3"));
        assertEquals(List.of("r1", "r3"), restored.copias(chunkId));
        assertEquals(1, restored.chunksEntre(11, 11).size());
    }

    @Test
    void mensagensE2E04CodificamEDecodificamCampos() {
        byte[] salt = new byte[32];
        byte[] nonce = new byte[12];
        byte[] payload = {1, 2, 3};
        String chunkId = "e".repeat(64);
        Wire.Data data = new Wire.Data("r1", "p1", chunkId, 1, salt, nonce, payload);
        assertArrayEquals(payload, Wire.decodeData(data.encode()).dados());

        Wire.Manifesto manifesto = new Wire.Manifesto(3, chunkId, 1, salt, nonce, payload);
        assertEquals(3, Wire.decodeManifesto(manifesto.encode()).versao());
        assertEquals("p2", Wire.decodeFetch(new Wire.Fetch("p2", chunkId).encode()).pedido());
        assertEquals(chunkId, Wire.decodeDelete(new Wire.Delete(chunkId).encode()).chunkId());

        Wire.Inventario inventario = new Wire.Inventario("r1", "p3", List.of(chunkId));
        assertEquals(List.of(chunkId), Wire.decodeInventario(inventario.encode()).chunkIds());
        assertEquals("p4", Wire.decodePedidoManifesto(
                new Wire.PedidoManifesto("p4").encode()).pedido());
        assertEquals("p5", Wire.decodePedidoInventario(
                new Wire.PedidoInventario("p5").encode()).pedido());
        assertArrayEquals(nonce, Wire.decodeDesafioPosse(
                new Wire.DesafioPosse("p6", chunkId, 4, 12, nonce).encode()).nonce());
        assertEquals("p7", Wire.decodeRespostaPosse(
                new Wire.RespostaPosse("r1", "p7", "hash").encode()).pedido());
    }

    @Test
    void recuperacaoParcialIndicaLsnsSemChunksNoCatalogo() throws Exception {
        Catalog catalog = new Catalog(temp.resolve("catalogo-vazio.txt"));
        Recovery recovery = new Recovery(temp, catalog, new ReplicaRegistry(ignored -> {}),
                new ReplicaProtocol(), null, new byte[32], ignored -> {});

        Recovery.Resultado result = recovery.recuperarComDetalhes(4, 8);

        assertTrue(result.registos().isEmpty());
        assertEquals(List.of("4-8"), result.lsnEmFalta());
    }

    @Test
    void recuperacaoTotalPersisteRegistosDisponiveisMesmoComLacunas() throws Exception {
        Catalog catalog = new Catalog(temp.resolve("catalogo-total.txt"));
        String recoveredId = "a".repeat(64);
        String lostId = "b".repeat(64);
        catalog.adicionar(new EntradaCatalogo(recoveredId, 1, 1, 100, List.of("r1"), "SELADO"));
        catalog.adicionar(new EntradaCatalogo(lostId, 2, 2, 100, List.of(), "SELADO"));
        List<String> events = new ArrayList<>();
        Recovery recovery = new Recovery(temp, catalog, new ReplicaRegistry(ignored -> {}),
                new ReplicaProtocol(), null, new byte[32], events::add);
        Recovery.Resultado result = new Recovery.Resultado(
                List.of(new Registo(1, 123, "autor", "canal", "texto")),
                List.of(recoveredId + "=r1"), List.of(), List.of("2"));

        recovery.guardarRecuperacaoTotal(1, 2, result);

        assertTrue(Files.readString(temp.resolve("registos.log")).contains(
                Base64.getEncoder().encodeToString("autor".getBytes(StandardCharsets.UTF_8))));
        assertEquals(List.of(recoveredId), catalog.entradas().stream()
                .map(EntradaCatalogo::chunkId).toList());
        assertTrue(events.stream().anyMatch(e -> e.startsWith("PERDA_RECUPERACAO;" + lostId)));
        assertTrue(events.stream().anyMatch(e -> e.equals("RECUPERADO;1;2;1")));
    }

    @Test
    void gcmInvalidoRegistaIntegridadeMesmoSemFalhaDeHash() throws Exception {
        byte[] key = new byte[32];
        byte[] plaintext = Chunk.serializar(List.of(new Registo(1, 123, "autor", "canal", "texto")));
        Sealed sealed = ChunkCrypto.seal(plaintext, key);
        byte[] wrongNonce = sealed.nonce().clone();
        wrongNonce[0] ^= 1;
        List<String> events = new ArrayList<>();
        Recovery recovery = new Recovery(temp, new Catalog(temp.resolve("integridade.txt")),
                new ReplicaRegistry(ignored -> {}), new ReplicaProtocol(), null, key, events::add);

        assertThrows(Exception.class, () -> recovery.decode(sealed.chunkId(),
                new Wire.Data("r1", "p1", sealed.chunkId(), sealed.keyVersion(),
                        sealed.salt(), wrongNonce, sealed.ciphertext())));
        byte[] wrongSalt = sealed.salt().clone();
        wrongSalt[0] ^= 1;
        assertThrows(Exception.class, () -> recovery.decode(sealed.chunkId(),
                new Wire.Data("r2", "p2", sealed.chunkId(), sealed.keyVersion(),
                        wrongSalt, sealed.nonce(), sealed.ciphertext())));
        byte[] wrongKey = key.clone();
        wrongKey[0] ^= 1;
        Recovery wrongKeyRecovery = new Recovery(temp,
                new Catalog(temp.resolve("integridade-chave.txt")),
                new ReplicaRegistry(ignored -> {}), new ReplicaProtocol(), null,
                wrongKey, events::add);
        assertThrows(Exception.class, () -> wrongKeyRecovery.decode(sealed.chunkId(),
                new Wire.Data("r3", "p3", sealed.chunkId(), sealed.keyVersion(),
                        sealed.salt(), sealed.nonce(), sealed.ciphertext())));
        assertTrue(events.contains("INTEGRIDADE;" + sealed.chunkId() + ";r1"));
        assertTrue(events.contains("INTEGRIDADE;" + sealed.chunkId() + ";r2"));
        assertTrue(events.contains("INTEGRIDADE;" + sealed.chunkId() + ";r3"));
    }

    @Test
    void falhas2E6AlteramHashENonceDosChunks() throws Exception {
        byte[] plaintext = "teste de falhas".getBytes(StandardCharsets.UTF_8);
        byte[] key = new byte[32];
        System.setProperty("tpf.falha2", "true");
        try {
            Sealed sealed = ChunkCrypto.sealChunk(plaintext, key);
            assertEquals(ChunkCrypto.sha256Hex(plaintext), sealed.chunkId());
            assertNotEquals(ChunkCrypto.sha256Hex(sealed.ciphertext()), sealed.chunkId());
        } finally {
            System.clearProperty("tpf.falha2");
        }
        System.setProperty("tpf.falha6", "true");
        try {
            Sealed sealed = ChunkCrypto.sealChunk(plaintext, key);
            assertArrayEquals(new byte[12], sealed.nonce());
        } finally {
            System.clearProperty("tpf.falha6");
        }
    }

    @Test
    void falha5FazRecuperacaoPararNaPrimeiraVersaoValida() {
        assertTrue(Recovery.aceitarVersaoManifesto(-1, 1));
        assertTrue(Recovery.aceitarVersaoManifesto(1, 2));
        System.setProperty("tpf.falha5", "true");
        try {
            assertTrue(Recovery.aceitarVersaoManifesto(-1, 1));
            assertFalse(Recovery.aceitarVersaoManifesto(1, 2));
        } finally {
            System.clearProperty("tpf.falha5");
        }
    }

    @Test
    void desafioEd25519VinculaIdEPrefixoAoNonce() throws Exception {
        var pair = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        String id = "replica";
        String nonce = Base64.getEncoder().encodeToString(new byte[32]);
        Signature signer = Signature.getInstance("Ed25519");
        signer.initSign(pair.getPrivate());
        signer.update(("tpf-registo|" + id + "|" + nonce).getBytes(StandardCharsets.UTF_8));
        String proof = Base64.getEncoder().encodeToString(signer.sign());

        PubSubHub hub = new PubSubHub(temp, ignored -> {}, (replica, message) -> {});
        assertTrue(hub.verificarProva(id, nonce, pair.getPublic(), proof));
        assertFalse(hub.verificarProva("outra", nonce, pair.getPublic(), proof));
        assertFalse(hub.verificarProva(id, nonce + "alterado", pair.getPublic(), proof));
    }

    @Test
    void escritaReplicadaSoMarcaDuravelComAcksValidos() throws Exception {
        ReplicaRegistry registry = new ReplicaRegistry(ignored -> {});
        for (int i = 0; i < Wire.R; i++) registry.onHeartbeat("r" + i, 0, 10_000_000);
        Catalog catalog = new Catalog(temp.resolve("catalogo.txt"));
        List<String> outbound = new ArrayList<>();
        List<String> events = new ArrayList<>();
        byte[] ciphertext = {1, 2, 3, 4};
        String chunkId = ChunkCrypto.sha256Hex(ciphertext);
        try (ReplicatedWriter writer = new ReplicatedWriter(registry, catalog, outbound::add, events::add)) {
            writer.selado(new ChunkSelado(chunkId, 10, 12, ciphertext, "1;header;nonce"));
            assertEquals(Wire.R, outbound.size());
            String first = outbound.get(0);
            String replicaId = first.substring(0, first.indexOf(';')).replace("tpf-r-", "");
            writer.mensagemReplica(replicaId, "ACK;outra-replica;" + chunkId + ";" + chunkId);
            writer.mensagemReplica(replicaId, "ACK;" + replicaId + ";" + chunkId + ";incorreto");
            assertTrue(catalog.copias(chunkId).isEmpty());
            writer.mensagemReplica(replicaId, "ACK;" + replicaId + ";" + chunkId + ";" + chunkId);
            int accepted = 1;
            for (int i = 1; i < outbound.size() && accepted < Wire.ackNecessarios(); i++) {
                String request = outbound.get(i);
                String otherId = request.substring(0, request.indexOf(';')).replace("tpf-r-", "");
                writer.mensagemReplica(otherId, "ACK;" + otherId + ";" + chunkId + ";" + chunkId);
                accepted++;
            }
            assertEquals(Wire.ackNecessarios(), catalog.copias(chunkId).size());
            assertEquals("DURAVEL", catalog.obter(chunkId).estado());
            assertTrue(events.stream().anyMatch(event -> event.equals("DURAVEL " + chunkId)));
            assertTrue(events.stream().anyMatch(event -> event.startsWith("ACK-REJEITADO " + chunkId)));
        }
    }
}
