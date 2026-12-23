package sibarum.elektro.queue.transport.uds;

import org.junit.jupiter.api.Test;
import sibarum.elektro.queue.message.PeerId;
import sibarum.elektro.queue.transport.Transport;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** {@link Transport#stopAccepting}: a dial is refused, the peers there are stay, and the address may be taken again. */
class UdsStopAcceptingTest {

    @Test
    void newPeersAreRefusedAndOldOnesStay(@TempDir java.nio.file.Path dir) throws Exception {
        java.nio.file.Path at = dir.resolve("s");
        BlockingQueue<Byte> heard = new LinkedBlockingQueue<>();
        BlockingQueue<Byte> next = new LinkedBlockingQueue<>();
        UdsTransport server = UdsTransport.listening(at);
        server.onFrame((source, frame) -> heard.add(frame.get()));
        start(server);
        Transport old = UdsTransport.connecting(at);
        start(old);
        send(old, 1);
        assertEquals((byte) 1, heard.poll(5, TimeUnit.SECONDS));

        server.stopAccepting();
        server.stopAccepting();
        Transport late = UdsTransport.connecting(at);
        assertThrows(ExecutionException.class, () -> start(late), "nobody listens");
        late.close();
        send(old, 2);
        assertEquals((byte) 2, heard.poll(5, TimeUnit.SECONDS), "the peer it had stays");

        Transport second = UdsTransport.listening(at);
        second.onFrame((source, frame) -> next.add(frame.get()));
        start(second);
        server.close();     // and leaves the address to the one that has it now
        Transport client = UdsTransport.connecting(at);
        start(client);
        send(client, 3);
        assertEquals((byte) 3, next.poll(5, TimeUnit.SECONDS));
        client.close();
        old.close();
        second.close();
    }

    private static void start(Transport t) throws Exception {
        t.start().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private static void send(Transport t, int b) {
        t.send(PeerId.BROADCAST, ByteBuffer.wrap(new byte[]{(byte) b}));
    }
}
