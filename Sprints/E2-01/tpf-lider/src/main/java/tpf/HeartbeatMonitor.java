package tpf;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class HeartbeatMonitor implements AutoCloseable {
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    public HeartbeatMonitor(ReplicaRegistry registry) {
        timer.scheduleAtFixedRate(() -> registry.atualizarEstados(System.currentTimeMillis()),
                Wire.PERIODO_HB_MS, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
    }
    @Override public void close() { timer.shutdownNow(); }
}
