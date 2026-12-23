package sibarum.elektro.queue.transport.tcp;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** {@link TcpTransport#connectTimeout}: a dial to a machine that does not answer ends when it is told to. */
class TcpConnectTimeoutTest {

    /** 192.0.2.0/24 is kept for documentation (RFC 5737), so no machine is there; a network may also say so at once. */
    @Test
    void aDialNobodyAnswersEndsAtItsBound() {
        TcpTransport client = TcpTransport.connecting("192.0.2.1", 9).connectTimeout(Duration.ofMillis(300));
        long from = System.nanoTime();
        try {
            ExecutionException e = assertThrows(ExecutionException.class,
                    () -> client.start().toCompletableFuture().get(1, TimeUnit.MILLISECONDS));
            long took = (System.nanoTime() - from) / 1_000_000;
            System.out.println("dial ended after " + took + " ms: " + e.getCause().getMessage());
            assertTrue(took < 3000, "not the system's 20 s: " + took + " ms");
        } finally {
            client.close();
        }
    }

    @Test
    void aDialAnsweredIsNotCutShort() throws Exception {
        TcpTransport server = TcpTransport.listening(0);
        server.start().toCompletableFuture().get(5, TimeUnit.SECONDS);
        TcpTransport client = TcpTransport.connecting("127.0.0.1", server.boundPort())
                .connectTimeout(Duration.ofSeconds(2));
        try {
            assertDoesNotThrow(() -> client.start().toCompletableFuture().get(5, TimeUnit.SECONDS));
        } finally {
            client.close();
            server.close();
        }
    }

    @Test
    void aNegativeBoundIsRefused() {
        assertThrows(IllegalArgumentException.class,
                () -> TcpTransport.connecting("127.0.0.1", 9).connectTimeout(Duration.ofMillis(-1)));
    }
}
