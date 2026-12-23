package sibarum.elektro.queue.transport.tcp;

import sibarum.elektro.queue.ElektroException;
import sibarum.elektro.queue.message.PeerId;
import sibarum.elektro.queue.transport.FrameListener;
import sibarum.elektro.queue.transport.PeerListener;
import sibarum.elektro.queue.transport.Transport;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A TCP {@link Transport} built on blocking sockets and virtual threads.
 *
 * <p>Because TCP is a byte stream while the SPI moves discrete frames, this transport
 * adds its own length delimiting: each opaque frame is written as a 4-byte big-endian
 * length followed by the frame bytes. This keeps the transport oblivious to the
 * elektro-Q {@code MessageHeader} it is carrying &mdash; framing here is independent of
 * message contents.
 *
 * <p>A transport is created in one of two modes: {@link #listening} accepts many peer
 * connections; {@link #connecting} dials a single remote. Each connection is served by
 * a dedicated virtual thread running a blocking read loop; writes are serialized per
 * connection. All callbacks ({@link FrameListener}, {@link PeerListener}) run on those
 * connection threads.
 *
 * <p><b>A peer that stops reading</b> fills its receive buffer, and a write to it then blocks — by default for
 * ever, holding that connection's write lock. {@link #sendTimeout} bounds it: a write still blocked after the
 * timeout drops the peer, so the send fails, the peer is reported disconnected, and the sender is free again.
 *
 * <p><b>A peer that vanishes</b> without closing, its machine or a router between gone, is not reported by TCP while
 * nothing is sent to it. {@link #liveness} finds it: each end writes an empty frame when it has written nothing for a
 * while, and drops a peer nothing has arrived from for longer. An empty frame is never handed to the
 * {@link FrameListener}, whether or not liveness is set here.
 */
public final class TcpTransport implements Transport {

    /** Upper bound on a single frame, guarding against a corrupt or hostile length prefix. */
    private static final int MAX_FRAME_BYTES = 64 * 1024 * 1024;

    /** What {@link #liveness} writes to a peer when there is nothing else to: a length of 0, and no bytes. */
    private static final byte[] BEAT = new byte[0];

    private static final PeerListener NO_PEER_LISTENER = new PeerListener() {
        @Override public void onConnected(PeerId peer) { }
        @Override public void onDisconnected(PeerId peer) { }
    };

    private enum Mode { LISTENING, CONNECTING }

    private final Mode mode;
    private final InetSocketAddress address;
    private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();
    private final ConcurrentHashMap<Long, Connection> connections = new ConcurrentHashMap<>();
    private final AtomicLong nextPeerId = new AtomicLong(1); // 0 is reserved for BROADCAST

    private volatile FrameListener frameListener = (source, frame) -> { };
    private volatile PeerListener peerListener = NO_PEER_LISTENER;
    private volatile ServerSocket serverSocket;
    private volatile boolean closed;
    /** How long one write may block before its peer is dropped; 0 for no bound. */
    private volatile long sendTimeoutNanos;
    /** How long a connection goes unwritten before it is written a {@link #BEAT}; 0 for no liveness. */
    private volatile long beatNanos;
    /** How long a read may wait for a byte before its peer is dropped, in milliseconds; 0 for no bound. */
    private volatile int silenceMillis;
    /** How long a dial may take, in milliseconds; 0 for as long as the system waits. */
    private volatile int connectMillis;
    /** The accept loop's thread, which {@link #close()} waits for: the port is not free until it is out of accept. */
    private volatile Thread acceptor;
    /** Set once it takes no more connections, whether or not it keeps the ones it has. */
    private volatile boolean stopped;

    private TcpTransport(Mode mode, InetSocketAddress address) {
        this.mode = mode;
        this.address = address;
    }

    /**
     * Bound how long a send may block on one peer: a write still blocked after {@code timeout} drops that peer,
     * so the send throws, {@code onDisconnected} follows, and nothing else waits behind it. {@code null} or zero for
     * no bound, the default. Set before {@link #start()}.
     */
    public TcpTransport sendTimeout(java.time.Duration timeout) {
        if (timeout != null && timeout.isNegative()) {
            throw new IllegalArgumentException("sendTimeout must not be negative, was " + timeout);
        }
        this.sendTimeoutNanos = timeout == null ? 0L : timeout.toNanos();
        return this;
    }

    /**
     * Keep each connection alive, and notice when its peer is not: an empty frame is written to a peer that has been
     * written nothing for {@code beat}, and a peer from which not one byte has arrived for {@code silence} is dropped,
     * and reported by {@code onDisconnected}. Off by default. Set before {@link #start()}.
     *
     * <p><b>Both ends must set it</b>, and this end's {@code silence} must be longer than the other's {@code beat}: an
     * idle peer that writes no beats is silent, and is dropped. Several times longer, so one late beat costs nothing.
     *
     * <p>Only waiting for bytes counts as silence. A large frame arriving slowly is not silent, and neither is a peer
     * whose last frame the listener is still busy with, since nothing is being read from it meanwhile.
     */
    public TcpTransport liveness(java.time.Duration beat, java.time.Duration silence) {
        if (beat.toMillis() <= 0 || silence.compareTo(beat) <= 0 || silence.toMillis() > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("liveness needs a beat of 1 ms or more and a longer silence, was "
                    + beat + " and " + silence);
        }
        this.beatNanos = beat.toNanos();
        this.silenceMillis = (int) silence.toMillis();
        return this;
    }

    /**
     * Bound how long {@link #start()} waits for the remote to answer when this transport dials: past {@code timeout} the
     * start fails. A machine that is gone answers nothing, and the system waits for it 20 s or more. {@code null} or
     * zero for no bound of its own, the default. It says nothing to a listening transport. Set before {@link #start()}.
     */
    public TcpTransport connectTimeout(java.time.Duration timeout) {
        if (timeout != null && (timeout.isNegative() || timeout.toMillis() > Integer.MAX_VALUE)) {
            throw new IllegalArgumentException("connectTimeout must be from 0 to " + Integer.MAX_VALUE + " ms, was "
                    + timeout);
        }
        this.connectMillis = timeout == null ? 0 : (int) Math.max(timeout.isZero() ? 0 : 1, timeout.toMillis());
        return this;
    }

    /** Write {@code connection} a {@link #BEAT} whenever nothing has been written to it for the beat's time. */
    private void beat(Connection connection) {
        while (serving(connection)) {
            long left = beatNanos - (System.nanoTime() - connection.wroteAt);
            if (left <= 0 && connection.writingSince == 0) {
                try {
                    connection.write(BEAT);
                } catch (ElektroException e) {
                    return;     // the write closed the socket, so the read loop reports the peer gone
                }
                continue;
            }
            try {
                // at least 1 ms; a write in progress is looked at again after a whole beat
                Thread.sleep(java.time.Duration.ofNanos(left > 0 ? Math.max(1_000_000L, left) : beatNanos));
            } catch (InterruptedException e) {
                return;         // the transport closed
            }
        }
    }

    /**
     * Drop any peer whose write has been blocked for longer than the send timeout. Closing its socket ends the
     * blocked write with an exception, which {@link Connection#write} turns into the timeout's own message.
     */
    private void watchWrites() {
        long period = Math.max(1_000_000L, sendTimeoutNanos / 4);
        while (!closed) {
            try {
                java.util.concurrent.locks.LockSupport.parkNanos(period);
                long now = System.nanoTime();
                for (Connection connection : connections.values()) {
                    long since = connection.writingSince;
                    if (since != 0 && now - since > sendTimeoutNanos) {
                        connection.timedOut = true;
                        connection.closeQuietly();
                    }
                }
            } catch (RuntimeException e) {
                System.err.println("[elektroq] tcp: the send-timeout watch faulted: " + e);
            }
        }
    }

    /** A server transport bound to {@code port} (0 selects an ephemeral port). */
    public static TcpTransport listening(int port) {
        return new TcpTransport(Mode.LISTENING, new InetSocketAddress(port));
    }

    /** A server transport bound to a specific address. */
    public static TcpTransport listening(InetSocketAddress bindAddress) {
        return new TcpTransport(Mode.LISTENING, bindAddress);
    }

    /** A client transport that dials {@code host:port} on {@link #start()}. */
    public static TcpTransport connecting(String host, int port) {
        return new TcpTransport(Mode.CONNECTING, new InetSocketAddress(host, port));
    }

    /** The actual bound port of a listening transport; only valid after {@link #start()}. */
    public int boundPort() {
        ServerSocket socket = serverSocket;
        if (socket == null) {
            throw new ElektroException("Transport is not a bound listener");
        }
        return socket.getLocalPort();
    }

    @Override
    public CompletionStage<Void> start() {
        CompletableFuture<Void> started = new CompletableFuture<>();
        try {
            if (mode == Mode.LISTENING) {
                ServerSocket socket = new ServerSocket();
                socket.setReuseAddress(true);
                socket.bind(address);
                this.serverSocket = socket;
                acceptor = Thread.ofVirtual().name("elektroq-tcp-accept").start(this::acceptLoop);
            } else {
                Socket socket = new Socket();
                socket.connect(address, connectMillis);
                register(socket);
            }
            if (sendTimeoutNanos > 0) {
                threads.submit(this::watchWrites);
            }
            started.complete(null);
        } catch (IOException e) {
            started.completeExceptionally(
                    new ElektroException("TCP transport failed to start: " + e.getMessage(), e));
        }
        return started;
    }

    @Override
    public void send(PeerId destination, ByteBuffer frame) {
        if (destination == null || destination.isBroadcast()) {
            byte[] bytes = drain(frame);
            for (Connection connection : connections.values()) {
                connection.write(bytes);
            }
        } else {
            Connection connection = connections.get(destination.handle());
            if (connection == null) {
                throw new ElektroException("No connected peer with id " + destination.handle());
            }
            connection.write(drain(frame));
        }
    }

    @Override
    public void onFrame(FrameListener listener) {
        this.frameListener = listener != null ? listener : (source, frame) -> { };
    }

    @Override
    public void onPeer(PeerListener listener) {
        this.peerListener = listener != null ? listener : NO_PEER_LISTENER;
    }

    @Override
    public void disconnect(PeerId peer) {
        Connection connection = connections.get(peer.handle());
        if (connection != null) {
            disconnect(connection);
        }
    }

    @Override
    public void stopAccepting() {
        stopped = true;
        ServerSocket socket = serverSocket;
        if (socket != null) {
            closeQuietly(socket);
        }
        awaitAcceptor();
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        stopAccepting();
        for (Connection connection : connections.values()) {
            connection.closeQuietly();
        }
        connections.clear();
        threads.shutdownNow();
    }

    // --- internals --------------------------------------------------------------

    /**
     * Wait for the accept loop to end, so that when {@link #close()} returns the port can be listened at again, and no
     * connection it was taking in is left open behind it. The loop may itself be in application code, or be the caller.
     */
    private void awaitAcceptor() {
        Thread loop = acceptor;
        if (loop == null || loop == Thread.currentThread()) {
            return;
        }
        try {
            loop.join(java.time.Duration.ofSeconds(1));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Accepts until the transport stops accepting.
     *
     * <p>A listener that faults while the transport still believes it is open is the one failure here that
     * nothing downstream can infer: {@code state()} still says open, {@link #boundPort()} still answers, and
     * the refusal lands at whichever client dials next. It is reported rather than returned from quietly.
     */
    private void acceptLoop() {
        ServerSocket socket = serverSocket;
        while (!stopped) {
            Socket accepted;
            try {
                accepted = socket.accept();
            } catch (IOException e) {
                if (!stopped) {
                    fault("listener on " + address + " faulted; no further connections will be accepted", e);
                }
                return;
            }
            if (stopped) {
                closeQuietly(accepted);
                return;
            }
            try {
                register(accepted);
            } catch (IOException e) {
                // It left before it was taken into service, as a probe may: the listener has not faulted.
                closeQuietly(accepted);
            } catch (RuntimeException e) {
                if (closed) {
                    closeQuietly(accepted);
                    return;
                }
                // register() runs peerListener.onConnected inline, so application code shares this thread.
                // Letting it through would end the accept loop for good — and end it inside a submitted task,
                // where the throwable goes into a Future nobody reads. One peer's registration failing is not
                // a reason to stop serving the rest.
                fault("registering an accepted connection failed", e);
            }
        }
    }

    /**
     * Takes a connected socket into service: registered, announced, and then read from.
     *
     * <p>The announcement is application code, and a throw from it used to leave this peer registered and
     * never served: nothing submits its read loop, so no {@code readLoop} finally-block ever runs to strike it
     * off. It would sit in the map holding a socket nobody reads, a broadcast would write into it, and the first
     * one to fill the peer's receive buffer would block {@link #send} for every other peer behind that
     * connection's write lock. So the registration is undone before the fault leaves here — a peer the
     * application refused to accept is not a peer. {@code onDisconnected} is deliberately not called:
     * {@code onConnected} never returned, so there is no connection the application believes in.
     */
    private void register(Socket socket) throws IOException {
        socket.setTcpNoDelay(true);
        socket.setSoTimeout(silenceMillis);
        Connection connection = new Connection(new PeerId(nextPeerId.getAndIncrement()), socket);
        connections.put(connection.peer.handle(), connection);
        try {
            peerListener.onConnected(connection.peer);
        } catch (RuntimeException e) {
            connections.remove(connection.peer.handle());
            connection.closeQuietly();
            throw e;
        }
        if (closed) {       // while it was being taken in: close() may not have seen it
            disconnect(connection);
            return;
        }
        threads.submit(() -> readLoop(connection));
        if (beatNanos > 0) {
            threads.submit(() -> beat(connection));
        }
    }

    private void readLoop(Connection connection) {
        try {
            DataInputStream in = connection.in;
            while (serving(connection)) {
                int length = in.readInt();
                connection.spoke = true;
                if (length < 0 || length > MAX_FRAME_BYTES) {
                    throw new ElektroException("Illegal frame length: " + length);
                }
                if (length == 0) {
                    continue;       // a beat: that it arrived is all it says
                }
                byte[] frame = new byte[length];
                in.readFully(frame);
                dispatch(connection, frame);
            }
        } catch (EOFException eof) {
            // Peer closed the connection cleanly.
        } catch (SocketTimeoutException e) {
            if (serving(connection)) {
                System.err.println("[elektroq] tcp: nothing arrived from peer " + connection.peer.handle() + " for "
                        + silenceMillis + " ms; the peer was dropped");
            }
        } catch (IOException e) {
            // One reset before it said anything is a load balancer's check, or a dialler that thought again: no fault.
            if (serving(connection) && (connection.spoke || !(e instanceof SocketException))) {
                fault("connection to peer " + connection.peer.handle() + " faulted", e);
            }
        } catch (ElektroException e) {
            // A framing fault: the length prefix did not describe a frame, so the stream position is no longer
            // trustworthy and this connection cannot be resynchronised. Unlike a listener fault it is terminal.
            fault("framing error on peer " + connection.peer.handle() + "; dropping the connection", e);
        } finally {
            disconnect(connection);
        }
    }

    /**
     * Hands one frame to the listener, absorbing a fault in it.
     *
     * <p>The frame has already been consumed in full by the time this runs — framing is the length prefix and
     * nothing else, decided here and independent of what the payload turns out to be — so the stream is still
     * in sync and a listener that throws has not cost us the connection. Reported and skipped, therefore,
     * rather than escaping into {@code threads.submit} where it would be filed in an unread {@code Future} and
     * surface only as a peer that disconnected for no stated reason.
     */
    private void dispatch(Connection connection, byte[] frame) {
        try {
            frameListener.onFrame(connection.peer, ByteBuffer.wrap(frame));
        } catch (RuntimeException e) {
            fault("frame listener failed on a " + frame.length + "-byte frame from peer "
                    + connection.peer.handle() + "; frame dropped", e);
        }
    }

    /**
     * The last-resort report for a fault on a thread with no caller to throw to.
     *
     * <p>stderr because this module has no probe and no logger, and a fault nobody hears about is the failure
     * this reporting exists to prevent — see {@code Fatal} in atchung-core for the same argument at more
     * length. A transport that grows a diagnostic seam should route these through it instead.
     */
    private static void fault(String what, Throwable cause) {
        System.err.println("[elektroq] tcp: " + what + ": " + cause);
        cause.printStackTrace(System.err);
    }

    /** Whether {@code connection} is still ours to read: not once it was disconnected, or the transport closed. */
    private boolean serving(Connection connection) {
        return !closed && connections.containsKey(connection.peer.handle());
    }

    private void disconnect(Connection connection) {
        if (connections.remove(connection.peer.handle()) != null) {
            connection.closeQuietly();
            peerListener.onDisconnected(connection.peer);
        }
    }

    private static byte[] drain(ByteBuffer buffer) {
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(bytes);
        return bytes;
    }

    private static void closeQuietly(java.io.Closeable socket) {
        try {
            socket.close();
        } catch (IOException ignored) {
            // best effort
        }
    }

    /** One peer connection: a socket, its buffered streams, and a per-connection write lock. */
    private final class Connection {
        /** Whether anything has arrived from it; only its read loop asks. */
        boolean spoke;

        private final PeerId peer;
        private final Socket socket;
        private final DataInputStream in;
        private final DataOutputStream out;
        private final Object writeLock = new Object();
        /** When the write in progress began, by {@link System#nanoTime()}; 0 when none is. */
        volatile long writingSince;
        /** When the last write ended, by {@link System#nanoTime()}: a beat is due a beat's time after. */
        volatile long wroteAt = System.nanoTime();
        /** Set by the watch when it dropped this peer for a write that did not finish in time. */
        volatile boolean timedOut;

        Connection(PeerId peer, Socket socket) throws IOException {
            this.peer = peer;
            this.socket = socket;
            this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
            this.out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
        }

        void write(byte[] frame) {
            synchronized (writeLock) {
                writingSince = Math.max(1L, System.nanoTime());
                try {
                    out.writeInt(frame.length);
                    out.write(frame);
                    out.flush();
                } catch (IOException e) {
                    closeQuietly();
                    if (timedOut) {
                        throw new ElektroException("Send to peer " + peer.handle() + " timed out after "
                                + sendTimeoutNanos / 1_000_000L + " ms; the peer was dropped", e);
                    }
                    throw new ElektroException("Failed to send to peer " + peer.handle() + ": " + e.getMessage(), e);
                } finally {
                    wroteAt = System.nanoTime();
                    writingSince = 0L;
                }
            }
        }

        void closeQuietly() {
            try {
                socket.close();
            } catch (IOException ignored) {
                // best effort
            }
        }
    }
}
