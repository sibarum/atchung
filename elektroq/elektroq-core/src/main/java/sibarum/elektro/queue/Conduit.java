package sibarum.elektro.queue;

import sibarum.elektro.queue.message.MessageRegistry;
import sibarum.elektro.queue.message.MessageType;
import sibarum.elektro.queue.message.PeerId;
import sibarum.elektro.queue.transport.Transport;

import java.util.Set;
import java.util.concurrent.CompletionStage;

/**
 * The managing corner of elektro-Q's triad: owns a transport and its pool of peer
 * connections, and hands out {@link Action}s and {@link Subscription}s over it.
 *
 * <p>A conduit is the boundary between the transport-agnostic core and a concrete
 * transport (TCP now, UDP or shared memory later): callers build {@link Action}s to
 * emit and register {@link Actor}s to react, while the conduit handles framing,
 * connection pooling, peer lifecycle, and dispatch. The same {@link MessageRegistry}
 * that lets it decode inbound frames is shared with the codecs used to emit.
 *
 * <p>Obtain a conduit from a transport-specific builder, then {@link #start()} it.
 * Closing releases every connection and deactivates outstanding subscriptions.
 */
public interface Conduit extends AutoCloseable {

    /** Human-readable name for diagnostics and logging. */
    String name();

    /** Current lifecycle state. */
    ConduitState state();

    /** The registry of message types this conduit can emit and decode. */
    MessageRegistry registry();

    /** Brings the transport up. The stage completes once the conduit is {@code OPEN}. */
    CompletionStage<Void> start();

    /** Returns an emitter for {@code type}. Actions are cheap to obtain and reusable. */
    <T> Action<T> action(MessageType<T> type);

    /** Registers {@code actor} to react to messages of {@code type}. */
    <T> Subscription subscribe(MessageType<T> type, Actor<T> actor);

    /** Snapshot of the currently connected peers. */
    Set<PeerId> peers();

    /**
     * Calls {@code listener} as peers connect and disconnect, so an application can start and stop per-peer work
     * rather than poll {@link #peers()}. It runs on the transport's thread for that peer, or on the thread that called
     * {@link #disconnect}, after the conduit has
     * updated {@link #peers()}, and must not block. A listener that throws is reported and skipped: it neither
     * refuses the peer nor stops the other listeners.
     */
    void addPeerListener(sibarum.elektro.queue.transport.PeerListener listener);

    /** Stops calling {@code listener}. A listener that was never added is ignored. */
    void removePeerListener(sibarum.elektro.queue.transport.PeerListener listener);

    /**
     * Drops the connection to {@code peer} alone, as {@link Transport#disconnect} says: requests waiting on it fail,
     * and the peer listeners hear it go. A peer that is not connected is ignored.
     *
     * @throws UnsupportedOperationException if the transport cannot drop one peer
     */
    void disconnect(PeerId peer);

    /**
     * Takes no new peers and keeps the ones there are, as {@link Transport#stopAccepting} says, so that a listener may
     * finish with its peers after its address has stopped answering.
     *
     * @throws UnsupportedOperationException if the transport cannot
     */
    void stopAccepting();

    /** Closes the transport and all connections. Idempotent. */
    @Override
    void close();
}
