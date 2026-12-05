package sibarum.atchung;

import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

import sibarum.probe.Cause;
import sibarum.probe.Lane;
import sibarum.probe.Probe;
import sibarum.probe.Zone;

/**
 * A per-thread drain point for pumped subscriptions. Register handlers with {@link #subscribe}, then
 * call {@link #drain()} on one owner thread (e.g. a render/UI thread, once per frame) to deliver all
 * queued events there. This is how a single-threaded consumer pulls realtime events produced by any
 * number of publisher threads without giving up thread affinity.
 *
 * <p>{@code drain()} must be called from a single thread. {@code subscribe}/{@code close} are safe
 * from any thread.
 *
 * <p><b>Plain or ordered.</b> A plain pump ({@link Atchung#pump()}) drains mailbox by mailbox, so the order between
 * topics is the order they were subscribed in. An <em>ordered</em> pump ({@link Atchung#orderedPump()}) delivers its
 * messages in the order they arrived, across all its mailboxes: each message is stamped with an arrival number as it
 * is queued (one counter per pump, one atomic increment per message, a state write that supersedes a queued cell
 * taking the newer stamp), and a drain merges its mailboxes by stamp. Everything else — {@link #drain(long)},
 * {@link #wake()}, {@link Fold}, {@link Backpressure} and the overflow fault — is the same on both. A named mailbox in
 * an ordered pump writes the stamp at the end of its {@code enqueue} and {@code deliver} rows (docs/probe.md).
 *
 * <p><b>Is a message waiting for me?</b> {@link #hasQueued(Subscription)} and {@link #hasQueued(Subscription, Object)}
 * ask one subscription's mailbox, so that a long delivery can learn that what it is doing has been superseded: a
 * newer write to its own cell, or a stop, is waiting. One lock acquisition each and no allocation.
 */
public final class Pump {

    private final Atchung bus;
    private final CopyOnWriteArrayList<PumpedReg<?>> regs = new CopyOnWriteArrayList<>();

    /**
     * The arrival counter of an ordered pump, or null for a plain one. Read once at the start of each ordered drain,
     * which then delivers nothing stamped after what it read.
     */
    private final AtomicLong clock;

    /**
     * The mailboxes as an array, replaced whole on subscribe and close, for an ordered drain to walk by index: the
     * {@link #regs} list's iterator allocates, and a drain that runs per message must not. Guarded by {@link #regs}
     * for writes; read once per drain.
     */
    private volatile PumpedReg<?>[] mailboxes = new PumpedReg<?>[0];

    /**
     * The thread inside an ordered drain right now, or null. The taken batches belong to it, so only it may look into
     * them when it asks {@link #hasQueued(Subscription)}; any other thread is answered from the mailboxes alone.
     */
    private volatile Thread drainer;

    /**
     * Run by an ordered drain after it takes each mailbox's batch, for a test to queue a message in exactly the window
     * the cut-off exists for. Null outside tests; package-private, so nothing else can set it.
     */
    Runnable afterTake;

    /**
     * The monitor a thread parks on in {@link #drain(long)}.
     *
     * <p>Pump-level rather than per mailbox, because the question being waited on is <i>has anything at all
     * arrived</i> and a pump holds many mailboxes. One condition answers it; waiting on each mailbox's own
     * lock could not.
     */
    private final Object idle = new Object();

    /**
     * Whether a thread is parked right now. Read on every publish, so it is a plain field rather than
     * anything that has to be taken: a bus whose publish path pays for a feature nobody is using is a bus
     * that has made everyone pay for one caller.
     */
    private volatile boolean parked;

    /** Set by {@link #wake()} to end a park that nothing arrived for. Guarded by {@link #idle}. */
    private boolean woken;

    Pump(Atchung bus) {
        this(bus, false);
    }

    Pump(Atchung bus, boolean ordered) {
        this.bus = bus;
        this.clock = ordered ? new AtomicLong() : null;
    }

    /** @return whether this pump delivers in arrival order across its mailboxes; see {@link Atchung#orderedPump()}. */
    public boolean isOrdered() {
        return clock != null;
    }

    /**
     * Subscribe with pumped delivery and the default policy, {@link Backpressure#FAIL}: events queue into a
     * bounded mailbox, are delivered on the thread that calls {@link #drain()}, and an overflow stops the
     * process rather than losing one.
     *
     * <p>This is the overload to reach for. Losing events is a decision, and a decision should have to be
     * written down — so the lossy policies are available, and they are available by naming one.
     */
    public <T> Subscription subscribe(Topic<T> topic, Subscriber<T> subscriber, int capacity) {
        return subscribe(topic, subscriber, capacity, Backpressure.FAIL);
    }

    /**
     * As {@link #subscribe(Topic, Subscriber, int)}, into a mailbox named {@code mailbox}.
     *
     * <p>A named mailbox writes three more rows on the probe's {@code bus} lane — {@code enqueue}, {@code deliver}
     * and {@code drop}, each with the name first in its detail — so that a reader can say which mailbox a message
     * reached, and not only which topic it was published on. For a declared subscriber the name is its
     * {@code class#method}. See docs/probe.md for the rows.
     *
     * @param mailbox the mailbox's name, or {@code null} for an unnamed one; non-empty and holding no space
     */
    public <T> Subscription subscribe(String mailbox, Topic<T> topic, Subscriber<T> subscriber, int capacity) {
        return subscribe(mailbox, topic, subscriber, capacity, Backpressure.FAIL);
    }

    /**
     * Subscribe with pumped delivery: events queue into a bounded mailbox and are delivered on the
     * thread that calls {@link #drain()}.
     *
     * @param capacity     mailbox bound (ignored for {@link Backpressure#COALESCE_LATEST}, which is 1)
     * @param backpressure what happens when the mailbox is full at publish time
     */
    public <T> Subscription subscribe(Topic<T> topic, Subscriber<T> subscriber,
                                      int capacity, Backpressure backpressure) {
        return subscribe(topic, subscriber, capacity, backpressure, null);
    }

    /**
     * As {@link #subscribe(Topic, Subscriber, int, Backpressure)}, into a mailbox named {@code mailbox}. See
     * {@link #subscribe(String, Topic, Subscriber, int)} for what the name buys.
     */
    public <T> Subscription subscribe(String mailbox, Topic<T> topic, Subscriber<T> subscriber,
                                      int capacity, Backpressure backpressure) {
        return subscribe(mailbox, topic, subscriber, capacity, backpressure, null);
    }

    /**
     * Subscribe with pumped delivery and a {@link Fold}: the mailbox holds cells rather than events, so a write
     * supersedes the queued write to the same cell instead of queueing beside it.
     *
     * <p>The bound then counts <em>cells</em>, which is the number worth bounding — how much has changed since
     * the last drain, rather than how many times the producer said so. Read {@link Fold} before using this: it
     * carries the condition on the consumer that makes folding lossless, and a channel that does not meet it
     * must not fold.
     *
     * @param fold which cell each event writes, or {@code null} for an ordinary mailbox
     */
    public <T> Subscription subscribe(Topic<T> topic, Subscriber<T> subscriber,
                                      int capacity, Backpressure backpressure, Fold<T> fold) {
        return subscribe(null, topic, subscriber, capacity, backpressure, fold);
    }

    /**
     * As {@link #subscribe(Topic, Subscriber, int, Backpressure, Fold)}, into a mailbox named {@code mailbox}. See
     * {@link #subscribe(String, Topic, Subscriber, int)} for what the name buys.
     */
    public <T> Subscription subscribe(String mailbox, Topic<T> topic, Subscriber<T> subscriber,
                                      int capacity, Backpressure backpressure, Fold<T> fold) {
        return subscribe(mailbox, topic, subscriber, capacity, backpressure, fold, null);
    }

    /**
     * As {@link #subscribe(String, Topic, Subscriber, int, Backpressure, Fold)}, queueing only messages whose key is in
     * {@code keys}, as {@link Inbox#subscribe(Topic, Subscriber, int, java.util.Set)} filters: a message with another
     * key is never queued, so it neither takes a slot nor wakes the pump's thread. {@code null} for every message.
     *
     * @throws IllegalArgumentException when {@code keys} is given and {@code topic} has no key to filter by
     */
    public <T> Subscription subscribe(String mailbox, Topic<T> topic, Subscriber<T> subscriber,
                                      int capacity, Backpressure backpressure, Fold<T> fold,
                                      java.util.Set<?> keys) {
        Objects.requireNonNull(topic, "topic");
        if (keys != null && !topic.keyed()) {
            throw new IllegalArgumentException(topic.name() + " has no key to filter by: only a state topic, or an"
                    + " edge that declared a key, has one");
        }
        Objects.requireNonNull(subscriber, "subscriber");
        Objects.requireNonNull(backpressure, "backpressure");
        if (mailbox != null && (mailbox.isEmpty() || mailbox.indexOf(' ') >= 0)) {
            // A row puts the name in front of a number or a policy, and a reader splits it off at the space; a
            // name that is blank or holds one would read back as some other mailbox.
            throw new IllegalArgumentException("a mailbox name must be non-empty and hold no space: '"
                    + mailbox + "'");
        }

        PumpedReg<T> reg = new PumpedReg<>(mailbox, topic, subscriber, capacity, backpressure, fold,
                this::arrived, clock, keys);
        synchronized (regs) {
            regs.add(reg);
            mailboxes = regs.toArray(new PumpedReg<?>[0]);
        }
        Subscription busSub = bus.register(reg);
        return new PumpSubscription(reg, busSub);
    }

    /**
     * Deliver all queued events across this pump's subscriptions, on the calling thread.
     *
     * @return the total number of events delivered this drain
     */
    public int drain() {
        // One span for the whole drain, on the thread that owns it — which for a GUI is the render thread,
        // once per frame. A frame that ran long and a drain that ran long are then two rows in the same
        // table, and which contains which is answered by the self-time column rather than by guesswork.
        try (Zone z = Probe.zone(Lane.BUS, "pump drain")) {
            int delivered = 0;
            if (clock != null) {
                delivered = drainOrdered(Integer.MAX_VALUE);
            } else {
                for (PumpedReg<?> reg : regs) {
                    delivered += reg.drain();
                }
            }
            Probe.count(Lane.BUS, "pump delivered", delivered);
            return delivered;
        }
    }

    /**
     * An ordered pump's drain: read the counter, take from each mailbox, under its own lock, what is stamped at or
     * below what was read, and deliver it merged by stamp. Indexed loops over an array, so nothing is allocated.
     *
     * <p><b>Why the counter is read first, and the cut-off.</b> Mailboxes are taken one after another, not at once. A
     * message queued in mailbox A just after A was taken, followed by one queued in B before B is taken, would put
     * B's message in this drain and A's in the next: the later message overtaking the earlier. Both are stamped after
     * the counter was read, so the cut-off leaves both for the next drain, where they are merged in their order. And
     * nothing at or below the cut-off is missed: its stamp was taken under its mailbox's lock before the counter was
     * read, so it is in the mailbox when this drain takes that lock.
     *
     * <p>Whatever is left taken from an earlier drain (one whose handler threw, leaving other mailboxes' batches
     * untouched; or the batches of a drain this one was started inside) is delivered first, since everything in it
     * arrived before anything still queued.
     */
    private int drainOrdered(int max) {
        PumpedReg<?>[] boxes = mailboxes;
        Thread self = Thread.currentThread();
        Thread outer = drainer;
        drainer = self;
        long cause = Cause.current();
        try {
            int delivered = merge(boxes, max);
            if (delivered >= max) {
                return delivered;   // what is still taken is the next drain's, first, before anything is taken anew
            }
            long limit = clock.get();
            for (int i = 0; i < boxes.length; i++) {
                boxes[i].take(limit);
                Runnable seam = afterTake;
                if (seam != null) {
                    seam.run();
                }
            }
            return delivered + merge(boxes, max - delivered);
        } finally {
            Cause.exit(cause);
            drainer = outer;
        }
    }

    /** Deliver taken messages, the lowest stamp first, until none is left or {@code max} were delivered. */
    private static int merge(PumpedReg<?>[] boxes, int max) {
        int delivered = 0;
        while (delivered < max) {
            PumpedReg<?> next = null;
            long lowest = Long.MAX_VALUE;
            for (int i = 0; i < boxes.length; i++) {
                long stamp = boxes[i].nextStamp();
                if (stamp < lowest) {
                    lowest = stamp;
                    next = boxes[i];
                }
            }
            if (next == null) {
                return delivered;
            }
            try {
                next.deliverNext();
            } catch (RuntimeException | Error e) {
                next.dropTaken();
                throw e;
            }
            delivered++;
        }
        return delivered;
    }

    /**
     * Deliver at most {@code max} queued events, in their order of arrival, on the calling thread: a batch limit, for a
     * consumer that paces itself (a daemon delivering a frame at a time). What is left waits for the next drain and is
     * delivered first there, so the order across drains is still the order of arrival, and a handler's
     * {@link #hasQueued} still counts it.
     *
     * <p><b>An ordered pump's only.</b> A plain pump drains mailbox by mailbox, and a limit there would starve the
     * later mailboxes behind a busy earlier one.
     *
     * @param max the most to deliver; at least one
     * @return the number of events delivered, at most {@code max}
     * @throws IllegalArgumentException when {@code max} is less than one
     * @throws IllegalStateException    on a plain pump
     */
    public int drain(int max) {
        if (max < 1) {
            throw new IllegalArgumentException("a drain delivers at least one event, not " + max);
        }
        if (clock == null) {
            throw new IllegalStateException("a drain limit is an ordered pump's: a plain pump drains mailbox by"
                    + " mailbox, and a limit would starve the later mailboxes");
        }
        try (Zone z = Probe.zone(Lane.BUS, "pump drain")) {
            int delivered = drainOrdered(max);
            Probe.count(Lane.BUS, "pump delivered", delivered);
            return delivered;
        }
    }

    /**
     * {@link #drain(long)} with a batch limit: deliver at most {@code max} events, waiting up to {@code timeoutNanos}
     * when there are none. An ordered pump's only, as {@link #drain(int)}.
     */
    public int drain(long timeoutNanos, int max) {
        int delivered = drain(max);
        if (delivered > 0 || timeoutNanos <= 0) {
            return delivered;
        }
        park(timeoutNanos);
        return drain(max);
    }

    /**
     * Deliver queued events, or <b>wait up to {@code timeoutNanos} for some to arrive</b> and then deliver
     * them, on the calling thread.
     *
     * <p>This is what a consumer that has no loop of its own calls: a component whose only reason to wake is
     * its own mailbox. {@link #drain()} is for a consumer that already has a wake — a frame loop, which has
     * somewhere else to be and must never park here.
     *
     * <p><b>Waiting here does not block publishers.</b> The park releases the monitor it waits on and holds
     * no mailbox lock at all, so a publisher never queues behind a parked consumer. What a publisher can
     * briefly contend with is the drain's own copy of the queue, which is the same short critical section it
     * contends with today and which ends before any handler runs.
     *
     * <p><b>There is no untimed form, and that is deliberate.</b> A drain that waits forever on the wrong
     * thread — one that also publishes to this pump, or a frame loop that took the wrong overload — is a hung
     * application rather than a slow one. A timeout turns that mistake into a stall a profile can see. For a
     * shutdown that must not wait out the timeout, {@link #wake()}.
     *
     * <p><b>Do not park a virtual thread here.</b> A desktop application following Kronometer's advice runs
     * its timeline kernel on a single carrier, and blocking work placed on that carrier deadlocks against the
     * serialisation that makes the baton fast. A component belongs on a platform thread.
     *
     * @param timeoutNanos how long to wait when nothing is queued; zero or less waits not at all, which makes
     *                     this exactly {@link #drain()}
     * @return the number of events delivered
     */
    public int drain(long timeoutNanos) {
        int delivered = drain();
        if (delivered > 0 || timeoutNanos <= 0) {
            return delivered;
        }
        // Parked outside drain()'s probe zone, on purpose. Inside it, an idle component would be recorded as
        // a drain that took a second, and the BUS lane is the instrument that answers "why did we miss a
        // frame" — an instrument that reports waiting as work is worse than none.
        park(timeoutNanos);
        return drain();
    }

    /**
     * End a park now, whether or not anything arrived.
     *
     * <p>The shutdown half of {@link #drain(long)}: a component is stopped by saying so and waking it, and
     * without this a {@code Disposer} would have to wait out whatever timeout the component happened to pass.
     */
    public void wake() {
        synchronized (idle) {
            woken = true;
            idle.notifyAll();
        }
    }

    /** Told by a mailbox that something was queued — from the publisher's thread, holding no mailbox lock. */
    private void arrived() {
        if (!parked) {
            return;                 // nobody to wake, and nothing taken to find that out
        }
        synchronized (idle) {
            idle.notifyAll();
        }
    }

    private void park(long timeoutNanos) {
        long deadline = System.nanoTime() + timeoutNanos;
        synchronized (idle) {
            parked = true;
            try {
                // Re-checked rather than trusted: a publisher that read `parked` as false a moment before it
                // was set never signalled, and the event it queued is visible here through the mailbox lock
                // that hasPending takes. That is the case a bare wait would sleep through.
                while (!woken && !hasPending()) {
                    long left = deadline - System.nanoTime();
                    if (left <= 0) {
                        break;
                    }
                    idle.wait(Math.max(1, left / 1_000_000L));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                woken = false;
                parked = false;
            }
        }
    }

    /** @return whether any subscription still holds queued events. */
    public boolean hasPending() {
        for (PumpedReg<?> reg : regs) {
            if (reg.hasQueued()) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a message is waiting for {@code subscription}: the question for an edge topic, or a stop, whose every
     * message counts. Asked on the thread draining this pump, from inside a delivery, the answer also counts what an
     * ordered drain has taken from the mailbox and not yet delivered, which is still waiting as far as the handler can
     * tell; the delivery in progress does not count itself. Asked on any other thread, it answers from the mailbox.
     *
     * <p>One lock acquisition and no allocation, so a long delivery can ask between each step of its work.
     *
     * @param subscription a subscription made by this pump's {@code subscribe}
     * @throws IllegalArgumentException if it was not
     */
    public boolean hasQueued(Subscription subscription) {
        return mailbox(subscription).hasQueued(Thread.currentThread() == drainer);
    }

    /**
     * Whether a message is waiting for {@code subscription} that writes {@code cell}: the question for a state topic,
     * whose newer write for a key makes the one being delivered stale. The subscription must have been made with a
     * {@link Fold}, and {@code cell} is what that fold names for the message being asked about. Otherwise as
     * {@link #hasQueued(Subscription)}: one lock acquisition, no allocation.
     *
     * @param subscription a subscription made by this pump's {@code subscribe} with a {@link Fold}
     * @param cell         the cell, as the subscription's {@link Fold#cell} names it; not null
     * @throws IllegalArgumentException if the subscription is not this pump's, has no fold, or {@code cell} is null
     */
    public boolean hasQueued(Subscription subscription, Object cell) {
        return mailbox(subscription).hasQueued(cell, Thread.currentThread() == drainer);
    }

    private PumpedReg<?> mailbox(Subscription subscription) {
        if (subscription instanceof PumpSubscription s && s.pump() == this) {
            return s.reg;
        }
        throw new IllegalArgumentException("not a subscription of this pump: " + subscription);
    }

    private final class PumpSubscription implements Subscription {
        private final PumpedReg<?> reg;
        private final Subscription busSub;
        private volatile boolean active = true;

        PumpSubscription(PumpedReg<?> reg, Subscription busSub) {
            this.reg = reg;
            this.busSub = busSub;
        }

        Pump pump() {
            return Pump.this;
        }

        @Override
        public boolean isActive() {
            return active;
        }

        @Override
        public void pause() {
            busSub.pause();
        }

        @Override
        public void resume() {
            busSub.resume();
        }

        @Override
        public boolean isPaused() {
            return busSub.isPaused();
        }

        @Override
        public void close() {
            if (!active) {
                return;
            }
            active = false;
            busSub.close();
            synchronized (regs) {
                regs.remove(reg);
                mailboxes = regs.toArray(new PumpedReg<?>[0]);
            }
        }
    }
}
