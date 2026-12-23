package sibarum.elektro.queue.transport.tcp;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import sibarum.elektro.queue.message.PeerId;
import sibarum.elektro.queue.transport.PeerListener;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link TcpTransport#liveness}: a peer that says nothing is dropped, and one that is only idle, slow or waiting for a
 * busy listener is not. A plain socket stands for a peer that vanished: it stays open, and nothing comes from it.
 */
class TcpLivenessTest {

    private static final Duration BEAT = Duration.ofMillis(200);
    private static final Duration SILENCE = Duration.ofMillis(1000);
    /** Long enough for a link that is wrongly held silent to have been dropped. */
    private static final long WELL_PAST = 2500;

    private final CountDownLatch connected = new CountDownLatch(1);
    private final CountDownLatch disconnected = new CountDownLatch(1);
    private final BlockingQueue<Integer> frames = new LinkedBlockingQueue<>();
    private final TcpTransport server = TcpTransport.listening(0).liveness(BEAT, SILENCE);

    private void start() throws Exception {
        server.onPeer(new PeerListener() {
            @Override
            public void onConnected(PeerId p) {
                connected.countDown();
            }

            @Override
            public void onDisconnected(PeerId p) {
                disconnected.countDown();
            }
        });
        server.start().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private Socket dial() throws Exception {
        Socket socket = new Socket(InetAddress.getLoopbackAddress(), server.boundPort());
        assertTrue(connected.await(5, TimeUnit.SECONDS));
        return socket;
    }

    @AfterEach
    void close() {
        server.close();
    }

    @Test
    void aSilentPeerIsDroppedAndWasWrittenBeats() throws Exception {
        start();
        long from = System.nanoTime();
        try (Socket silent = dial()) {
            assertEquals(0, new DataInputStream(silent.getInputStream()).readInt(), "a beat: an empty frame");
            assertTrue(disconnected.await(10, TimeUnit.SECONDS), "dropped, and reported");
            long took = (System.nanoTime() - from) / 1_000_000;
            assertTrue(took >= SILENCE.toMillis() - 50, "not before its time: " + took + " ms");
        }
    }

    @Test
    void twoIdleEndsStayConnectedAndHearNoBeats() throws Exception {
        server.onFrame((peer, frame) -> frames.add(frame.remaining()));
        start();
        TcpTransport client = TcpTransport.connecting("127.0.0.1", server.boundPort()).liveness(BEAT, SILENCE);
        CountDownLatch dropped = new CountDownLatch(1);
        client.onFrame((peer, frame) -> frames.add(frame.remaining()));
        client.onPeer(new PeerListener() {
            @Override
            public void onConnected(PeerId p) {
            }

            @Override
            public void onDisconnected(PeerId p) {
                dropped.countDown();
            }
        });
        try {
            client.start().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertFalse(disconnected.await(WELL_PAST, TimeUnit.MILLISECONDS), "the listening end kept it");
            assertEquals(1, dropped.getCount(), "the connecting end kept it");
            assertTrue(frames.isEmpty(), "no beat is handed on");
            client.send(PeerId.BROADCAST, ByteBuffer.wrap(new byte[3]));
            assertEquals(3, frames.poll(5, TimeUnit.SECONDS), "and it carries");
        } finally {
            client.close();
        }
    }

    @Test
    void aFrameArrivingSlowlyIsNotSilence() throws Exception {
        server.onFrame((peer, frame) -> frames.add(frame.remaining()));
        start();
        try (Socket slow = dial()) {
            DataOutputStream out = new DataOutputStream(slow.getOutputStream());
            out.writeInt(10);
            for (int i = 0; i < 10; i++) {      // 2.5 s for one frame, no gap near the silence
                out.write(i);
                out.flush();
                Thread.sleep(250);
            }
            assertEquals(10, frames.poll(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void aBusyListenerIsNotItsPeersSilence() throws Exception {
        server.onFrame((peer, frame) -> {
            try {
                Thread.sleep(WELL_PAST);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            frames.add(frame.remaining());
        });
        start();
        try (Socket peer = dial()) {
            DataOutputStream out = new DataOutputStream(peer.getOutputStream());
            out.writeInt(1);
            out.write(7);
            out.flush();
            assertEquals(1, frames.poll(10, TimeUnit.SECONDS));
            assertEquals(1, disconnected.getCount(), "still connected when the listener is done");
        }
    }

    @Test
    void aSilenceNoLongerThanTheBeatIsRefused() {
        assertThrows(IllegalArgumentException.class, () -> TcpTransport.listening(0).liveness(BEAT, BEAT));
        assertThrows(IllegalArgumentException.class, () -> TcpTransport.listening(0).liveness(Duration.ZERO, BEAT));
    }
}
