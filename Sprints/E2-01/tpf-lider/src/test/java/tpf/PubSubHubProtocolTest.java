package tpf;

import org.java_websocket.WebSocket;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PubSubHubProtocolTest {
    @TempDir
    Path temp;

    @Test
    void tokenSoEConsumidoAposProvaValidaEImpossivelReutilizaLo() throws Exception {
        List<String> events = new ArrayList<>();
        PubSubHub hub = new PubSubHub(temp, events::add, (id, message) -> {});
        KeyPair intendedKey = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        KeyPair otherKey = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        String token = hub.gerarToken();

        List<String> invalidMessages = new ArrayList<>();
        WebSocket invalid = socket(invalidMessages);
        hub.onOpen(invalid, null);
        hub.onMessage(invalid, ola("replica", intendedKey, token));
        String nonce = nonce(invalidMessages);
        hub.onMessage(invalid, "PROVA;replica;" + assinar(otherKey, "replica", nonce));
        assertTrue(hub.replicaIds().isEmpty());
        assertTrue(events.stream().anyMatch(event -> event.startsWith("ERRO assinatura inválida")));

        List<String> acceptedMessages = new ArrayList<>();
        WebSocket accepted = socket(acceptedMessages);
        hub.onOpen(accepted, null);
        hub.onMessage(accepted, ola("replica", intendedKey, token));
        nonce = nonce(acceptedMessages);
        hub.onMessage(accepted, "PROVA;replica;" + assinar(intendedKey, "replica", nonce));
        assertTrue(acceptedMessages.contains("AUTENTICADA"));
        assertTrue(hub.replicaIds().contains("replica"));

        List<String> reusedMessages = new ArrayList<>();
        WebSocket reused = socket(reusedMessages);
        hub.onOpen(reused, null);
        hub.onMessage(reused, ola("outra", otherKey, token));
        nonce = nonce(reusedMessages);
        hub.onMessage(reused, "PROVA;outra;" + assinar(otherKey, "outra", nonce));
        assertFalse(hub.replicaIds().contains("outra"));
        assertTrue(events.stream().anyMatch(event -> event.startsWith("ERRO token inválido")));
        assertTrue(Files.readString(temp.resolve("replicas.txt"))
                .lines().allMatch(line -> line.startsWith("replica;")));
    }

    private static String ola(String id, KeyPair key, String token) {
        return "OLA;" + id + ";" + Base64.getEncoder().encodeToString(key.getPublic().getEncoded())
                + ";" + token;
    }

    private static String nonce(List<String> messages) {
        return messages.stream().filter(message -> message.startsWith("DESAFIO;"))
                .findFirst().orElseThrow().substring("DESAFIO;".length());
    }

    private static String assinar(KeyPair key, String id, String nonce) throws Exception {
        Signature signature = Signature.getInstance("Ed25519");
        signature.initSign(key.getPrivate());
        signature.update(("tpf-registo|" + id + "|" + nonce).getBytes(StandardCharsets.UTF_8));
        return Base64.getEncoder().encodeToString(signature.sign());
    }

    private static WebSocket socket(List<String> sentMessages) {
        return (WebSocket) Proxy.newProxyInstance(WebSocket.class.getClassLoader(),
                new Class<?>[]{WebSocket.class}, (proxy, method, args) -> switch (method.getName()) {
                    case "send" -> {
                        sentMessages.add((String) args[0]);
                        yield null;
                    }
                    case "close", "closeConnection", "sendPing", "sendPong" -> null;
                    case "isOpen", "isClosing", "isFlushAndClose" -> true;
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    case "toString" -> "test-websocket";
                    default -> null;
                });
    }
}
