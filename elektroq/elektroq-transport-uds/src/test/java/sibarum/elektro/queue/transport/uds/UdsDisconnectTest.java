package sibarum.elektro.queue.transport.uds;

import org.junit.jupiter.api.Test;
import sibarum.elektro.queue.message.PeerId;
import sibarum.elektro.queue.transport.PeerListener;
import sibarum.elektro.queue.transport.Transport;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/** Dropping one peer: both sides hear it, what was sent first arrives first, and the other peers stay up. */
class UdsDisconnectTest {

    /** Everything a side hears, in order: {@code +id}, {@code -id}, or a frame's text. */
    private static BlockingQueue<String> hear(Transport transport) {
        BlockingQueue<String> heard = new LinkedBlockingQueue<>();
        transport.onPeer(new PeerListener() {
            @Override public void onConnected(PeerId peer) {
                heard.add("+" + peer.handle());
            }

            @Override public void onDisconnected(PeerId peer) {
                heard.add("-" + peer.handle());
            }
        });
        transport.onFrame((source, frame) -> heard.add(StandardCharsets.UTF_8.decode(frame).toString()));
        return heard;
    }

    private static ByteBuffer text(String s) {
        return ByteBuffer.wrap(s.getBytes(StandardCharsets.UTF_8));
    }

    private static String next(BlockingQueue<String> heard) throws InterruptedException {
        return heard.poll(5, TimeUnit.SECONDS);
    }

    @Test
    void onePeerIsDroppedAfterWhatItWasSentAndTheOtherStays() throws Exception {
        Path path = Path.of(System.getProperty("java.io.tmpdir"), "elektroq-drop-" + System.nanoTime() + ".sock");
        UdsTransport server = UdsTransport.listening(path);
        try (server) {
            BlockingQueue<String> atServer = hear(server);
            server.start().toCompletableFuture().get(5, TimeUnit.SECONDS);
            try (Transport first = UdsTransport.connecting(path);
                 Transport second = UdsTransport.connecting(path)) {
                BlockingQueue<String> atFirst = hear(first);
                BlockingQueue<String> atSecond = hear(second);
                first.start().toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertEquals("+1", next(atServer));
                second.start().toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertEquals("+2", next(atServer));
                assertEquals("+1", next(atFirst));
                assertEquals("+1", next(atSecond));

                server.send(new PeerId(1), text("last"));
                server.disconnect(new PeerId(1));
                server.disconnect(new PeerId(1));
                assertEquals("-1", next(atServer), "told once");
                assertEquals("last", next(atFirst), "what was sent before the drop arrives");
                assertEquals("-1", next(atFirst), "then the drop");

                server.send(PeerId.BROADCAST, text("still here"));
                assertEquals("still here", next(atSecond));
                second.send(PeerId.BROADCAST, text("me too"));
                assertEquals("me too", next(atServer), "nothing more was heard of the first");
                assertNull(atFirst.poll());
            }
        }
    }
}
