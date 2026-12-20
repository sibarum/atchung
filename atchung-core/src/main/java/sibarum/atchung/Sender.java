package sibarum.atchung;

import java.util.Objects;

import sibarum.probe.Cause;

/**
 * How a component in a {@link Tick} sends on one topic. Taken from the component's own {@link Inbox}
 * ({@link Inbox#sender}), because that is how a send knows where it stands:
 *
 * <ul>
 *   <li><b>Inside one of the inbox's deliveries</b>, the send belongs to the round. It goes into the inbox's outbox
 *       and reaches its subscribers when the round ends, in the order {@link Tick} describes.</li>
 *   <li><b>Anywhere else</b> (a component's constructor, a thread that is not delivering to it), it is a message from
 *       outside, and is published as {@link Atchung#publish} would, which stages it for the next tick.</li>
 * </ul>
 *
 * <p>A sender belongs to the component whose inbox made it. Handed to another component, its sends would be filed
 * as that component's and its order would be wrong, which is why a framework builds senders and never shares one.
 *
 * <p>The other kind is {@link #outside}: a sender for a thread that reads from outside the process. It belongs to
 * no inbox, since it is never inside a delivery. And for a test there is {@link #collecting}, which keeps what is sent
 * in a list and has no bus at all.
 */
public final class Sender<T> {

    private final Inbox inbox;
    private final Topic<T> topic;
    /** For an {@link #outside} sender, its bus and the source each send begins a cause of; else null. */
    private final Atchung bus;
    private final Cause.Source source;
    /** For a {@link #collecting} sender, where what it sends goes; else null. */
    private final java.util.List<? super T> collected;
    /** For a {@link #paced} sender: wait for room in each hearer before publishing. */
    private final boolean paced;
    /** For a {@link #daemon} sender: a send made inside a cause carries it, and only one made in none begins one. */
    private final boolean keeps;

    Sender(Inbox inbox, Topic<T> topic) {
        this.inbox = inbox;
        this.topic = topic;
        this.bus = null;
        this.source = null;
        this.collected = null;
        this.paced = false;
        this.keeps = false;
    }

    private Sender(Atchung bus, Topic<T> topic, Cause.Source source) {
        this(bus, topic, source, false);
    }

    private Sender(Atchung bus, Topic<T> topic, Cause.Source source, boolean paced) {
        this(bus, topic, source, paced, false);
    }

    private Sender(Atchung bus, Topic<T> topic, Cause.Source source, boolean paced, boolean keeps) {
        this.inbox = null;
        this.topic = topic;
        this.bus = bus;
        this.source = source;
        this.collected = null;
        this.paced = paced;
        this.keeps = keeps;
    }

    private Sender(Topic<T> topic, java.util.List<? super T> collected) {
        this.inbox = null;
        this.topic = topic;
        this.bus = null;
        this.source = null;
        this.collected = collected;
        this.paced = false;
        this.keeps = false;
    }

    /**
     * A sender for a thread outside every tick that reads from outside the process: each send begins a new cause of
     * {@code source}, since the message arrives from outside as input does, so whoever traces it back finds where it
     * came from rather than nothing. Otherwise an ordinary publish: a mailbox it overflows fails as any does, and a
     * publisher that can outrun its readers batches what it sends.
     */
    public static <T> Sender<T> outside(Atchung bus, Topic<T> topic, Cause.Source source) {
        return new Sender<>(Objects.requireNonNull(bus, "bus"), Objects.requireNonNull(topic, "topic"),
                Objects.requireNonNull(source, "source"));
    }

    /**
     * {@link #outside}, except that a send made inside a cause carries it, and only one made in none begins a new cause
     * of {@code source}: for a thread off every tick that both reads from outside and handles deliveries, a daemon. Its
     * own reads are in no cause and begin one, as input does; what it sends while handling a message, or at the end of
     * a batch it entered a cause for, is that message's doing and says so (vexelray-framework's
     * {@code docs/plans/flows-first.md}, P2: a flow run's cause reaches through a daemon).
     */
    public static <T> Sender<T> daemon(Atchung bus, Topic<T> topic, Cause.Source source) {
        return new Sender<>(Objects.requireNonNull(bus, "bus"), Objects.requireNonNull(topic, "topic"),
                Objects.requireNonNull(source, "source"), false, true);
    }

    /**
     * {@link #outside}, except that a send waits, on the sender's thread, until every inbox subscription that takes the
     * message has room for one more edge, and then publishes. For a thread that reads from outside and may rest (a
     * source's run): waiting is the push-back that reaches whatever it reads from, since it stops reading and the pipe
     * fills, where an ordinary publish would overflow its slowest reader and fail (vexelray-framework components.md,
     * section 15). Room is what is staged and queued against the subscription's capacity; a state topic never waits.
     * Only inbox subscriptions are waited for: a pumped subscriber fails as before.
     *
     * <p><b>Never from a thread that drains what it waits for</b>, a tick's lane or a frame loop's: it would wait on
     * itself. <b>An interrupt ends the wait</b> and the message is not sent, with the interrupt flag set again: the
     * thread is being stopped, and what it reads next answers the interrupt as a read does. Two paced senders racing for
     * a reader's last slot can both pass and overflow it, which fails as any publisher's overflow does.
     */
    public static <T> Sender<T> paced(Atchung bus, Topic<T> topic, Cause.Source source) {
        return new Sender<>(Objects.requireNonNull(bus, "bus"), Objects.requireNonNull(topic, "topic"),
                Objects.requireNonNull(source, "source"), true);
    }

    /**
     * A sender for a test, which adds each message to {@code into} on the thread that sends it, at once, with no bus,
     * tick or inbox: what a job, a source or a widget sends is read straight off the list. It is what a test of a part
     * that takes a sender needs and nothing more, since {@code Sender} is no functional interface
     * (Vexplore framework-notes FN-16). Not for application code: it delivers to nobody. A part that sends from
     * another thread wants a list that is safe there ({@code Collections.synchronizedList}).
     *
     * {@snippet :
     * List<Progress> sent = new ArrayList<>();
     * new Copier(Sender.collecting(PROGRESS, sent)).copy(from, to);
     * assertEquals(3, sent.size());
     * }
     */
    public static <T> Sender<T> collecting(Topic<T> topic, java.util.List<? super T> into) {
        return new Sender<>(Objects.requireNonNull(topic, "topic"), Objects.requireNonNull(into, "into"));
    }

    /** The topic this sends on. */
    public Topic<T> topic() {
        return topic;
    }

    /** Send {@code event}: in this round when called from a delivery to this sender's inbox, else as a publish. */
    public void send(T event) {
        Objects.requireNonNull(event, "event");
        if (collected != null) {
            collected.add(event);
        } else if (source != null) {
            if (paced && !awaitRoom(event)) {
                return;
            }
            long now = Cause.current();
            long previous = Cause.enter(keeps && now != Cause.NONE ? now : source.next());
            try {
                bus.publish(topic, event);
            } finally {
                Cause.exit(previous);
            }
        } else if (inbox.delivering == Thread.currentThread()) {
            inbox.post(topic, event);
        } else {
            inbox.tick.bus.publish(topic, event);
        }
    }

    /** Wait until every inbox subscription that takes {@code event} has room; false when interrupted. */
    private boolean awaitRoom(T event) {
        Atchung.Reg<?>[] regs = bus.registered(topic);
        if (regs == null) {
            return true;
        }
        for (Atchung.Reg<?> r : regs) {
            if (r instanceof TickReg<?> t && !t.isPaused() && t.acceptsAny(event) && !t.awaitRoom()) {
                return false;
            }
        }
        return true;
    }

    @Override
    public String toString() {
        return "Sender[" + topic.name() + " from "
                + (collected != null ? "a test" : source != null ? source.name() : inbox.name) + "]";
    }
}
