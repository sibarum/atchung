package sibarum.elektro.queue.transport.tcp;

import org.junit.jupiter.api.Test;
import sibarum.elektro.queue.message.PeerId;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What a load balancer's plain TCP check does to a listener: it connects and leaves without a word, some by closing and
 * some, HAProxy among them, by a reset. It is not a fault, and the listener goes on.
 */
class TcpProbeTest {

    @Test
    void aProbeIsNotAFaultAndTheListenerGoesOn() throws Exception {
        ByteArrayOutputStream said = new ByteArrayOutputStream();
        PrintStream err = System.err;
        TcpTransport server = TcpTransport.listening(0);
        CountDownLatch heard = new CountDownLatch(1);
        server.onFrame((source, frame) -> heard.countDown());
        System.setErr(new PrintStream(said, true));
        try {
            server.start().toCompletableFuture().get(5, TimeUnit.SECONDS);
            for (int i = 0; i < 200; i++) {
                try (Socket probe = new Socket()) {
                    if (i % 2 == 0) {
                        probe.setSoLinger(true, 0);     // its close is a reset
                    }
                    probe.connect(new InetSocketAddress(InetAddress.getLoopbackAddress(), server.boundPort()), 2000);
                }
            }
            TcpTransport client = TcpTransport.connecting("127.0.0.1", server.boundPort());
            try {
                client.start().toCompletableFuture().get(5, TimeUnit.SECONDS);
                client.send(PeerId.BROADCAST, ByteBuffer.wrap(new byte[]{1}));
                assertTrue(heard.await(5, TimeUnit.SECONDS), "the listener still serves: " + said);
            } finally {
                client.close();
            }
        } finally {
            System.setErr(err);
            server.close();
        }
        assertEquals("", said.toString());
    }

    /** A port is closed with a peer on it and opened again at once, over and over, as one that comes and goes is. */
    @Test
    void aPortIsListenedAtAgainAtOnce() throws Exception {
        int port = 0;
        for (int i = 0; i < 200; i++) {
            TcpTransport server = TcpTransport.listening(port);
            server.start().toCompletableFuture().get(5, TimeUnit.SECONDS);
            port = server.boundPort();
            TcpTransport client = TcpTransport.connecting("127.0.0.1", port);
            client.start().toCompletableFuture().get(5, TimeUnit.SECONDS);
            server.close();
            client.close();
        }
    }
}
