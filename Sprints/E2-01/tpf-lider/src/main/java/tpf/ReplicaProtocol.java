package tpf;

import java.util.Map;
import java.util.AbstractMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

public final class ReplicaProtocol {
    private record PendingData(String replica, String chunkId, CompletableFuture<Wire.Data> future) {}
    private record PendingInventory(String replica, CompletableFuture<Wire.Inventario> future) {}
    private record PendingPossession(String replica, CompletableFuture<String> future) {}
    private final Map<String, PendingData> dados = new ConcurrentHashMap<>();
    private final Map<String, PendingInventory> inventarios = new ConcurrentHashMap<>();
    private final Map<String, PendingPossession> posses = new ConcurrentHashMap<>();
    private final LinkedBlockingQueue<Map.Entry<String, Wire.Manifesto>> manifestos =
            new LinkedBlockingQueue<>();
    private volatile PubSubHub hub;

    public void setHub(PubSubHub hub) {
        this.hub = hub;
    }

    public void publish(String topic, String message) {
        PubSubHub current = hub;
        if (current == null) throw new IllegalStateException("Hub não disponível");
        current.publish(topic, message);
    }

    public String novoPedido() {
        return UUID.randomUUID().toString();
    }

    public CompletableFuture<Wire.Data> pedirDados(String replica, String pedido) {
        CompletableFuture<Wire.Data> result = new CompletableFuture<>();
        dados.put(pedido, new PendingData(replica, null, result));
        result.whenComplete((ignored, failure) -> dados.remove(pedido));
        return result;
    }

    public CompletableFuture<Wire.Inventario> pedirInventario(String replica, String pedido) {
        CompletableFuture<Wire.Inventario> result = new CompletableFuture<>();
        inventarios.put(pedido, new PendingInventory(replica, result));
        result.whenComplete((ignored, failure) -> inventarios.remove(pedido));
        publish("tpf-r-" + replica, "INVENTARIO?;" + pedido);
        return result;
    }

    public CompletableFuture<String> desafiar(String replica, String pedido) {
        CompletableFuture<String> result = new CompletableFuture<>();
        posses.put(pedido, new PendingPossession(replica, result));
        result.whenComplete((ignored, failure) -> posses.remove(pedido));
        return result;
    }

    public void receber(String authenticatedId, String message) {
        try {
            if (message.startsWith("DATA;")) {
                Wire.Data data = Wire.decodeData(message);
                if (!authenticatedId.equals(data.replica())) return;
                PendingData pending = dados.get(data.pedido());
                if (pending != null && pending.replica().equals(authenticatedId)
                        && (pending.chunkId() == null || pending.chunkId().equals(data.chunkId())))
                    pending.future().complete(data);
            } else if (message.startsWith("INVENTARIO;")) {
                Wire.Inventario inventario = Wire.decodeInventario(message);
                if (!authenticatedId.equals(inventario.replica())) return;
                PendingInventory pending = inventarios.get(inventario.pedido());
                if (pending != null && pending.replica().equals(authenticatedId))
                    pending.future().complete(inventario);
            } else if (message.startsWith("MANIFESTO;")) {
                manifestos.offer(new AbstractMap.SimpleImmutableEntry<>(authenticatedId,
                        Wire.decodeManifesto(message)));
            } else if (message.startsWith("POSSE;")) {
                String[] p = message.split(";", -1);
                if (p.length != 4 || !authenticatedId.equals(p[1])) return;
                PendingPossession pending = posses.get(p[2]);
                if (pending != null && pending.replica().equals(authenticatedId))
                    pending.future().complete(p[3]);
            }
        } catch (RuntimeException ignored) {
            // Invalid or unsolicited responses are ignored; the matching request times out.
        }
    }

    public Wire.Data pedirChunk(String replica, String chunkId, long timeoutMs) throws Exception {
        String pedido = novoPedido();
        CompletableFuture<Wire.Data> future = pedirDados(replica, pedido);
        dados.put(pedido, new PendingData(replica, chunkId, future));
        try {
            publish("tpf-r-" + replica, "FETCH;" + pedido + ";" + chunkId);
            return future.get(timeoutMs, TimeUnit.MILLISECONDS);
        } finally {
            future.cancel(true);
            dados.remove(pedido);
        }
    }

    public Wire.Inventario esperarInventario(String replica, String pedido, long timeoutMs)
            throws Exception {
        return pedirInventario(replica, pedido).get(timeoutMs, TimeUnit.MILLISECONDS);
    }

    public Map.Entry<String, Wire.Manifesto> esperarManifesto(long timeoutMs) throws InterruptedException {
        return manifestos.poll(timeoutMs, TimeUnit.MILLISECONDS);
    }

    public void limparManifestos() {
        manifestos.clear();
    }

    public CompletableFuture<String> esperarPosse(String replica, String pedido, String chunkId,
                                                  long inicio, long comprimento, byte[] nonce) {
        CompletableFuture<String> future = desafiar(replica, pedido);
        publish("tpf-r-" + replica, "POSSE?;" + pedido + ";" + chunkId + ";" + inicio + ";"
                + comprimento + ";" + Wire.b64(nonce));
        return future;
    }
}
