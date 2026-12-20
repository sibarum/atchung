package sibarum.atchung;

import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import sibarum.probe.Cause;
import sibarum.probe.Lane;
import sibarum.probe.Probe;

/**
 * A pumped subscriber's bounded mailbox. {@link #deliver(Object)} runs on publisher threads and only
 * enqueues (applying the {@link Backpressure} policy); {@link #drain()} runs on the pump's owner
 * thread and invokes the subscriber for each queued event. This is the thread hand-off that gives
 * pumped subscribers their affinity: events are produced anywhere, consumed where {@code drain()} is called.
 *
 * <p>With a {@link Fold} the mailbox holds <em>cells</em> rather than events: a write supersedes the queued
 * write to the same cell instead of taking a slot beside it, so the queue grows with how much changed and not
 * with how fast the producer ran. The two backings are kept apart deliberately — a channel with no fold uses
 * the same {@link ArrayDeque} it always did, and pays nothing for a feature it is not using.
 *
 * <p><b>A drain allocates nothing in steady state.</b> The GUI drains every pump every frame, so a drain that
 * copied its queue would be garbage made per frame per mailbox for the privilege of handing events over. Instead
 * the queue is <em>double-buffered</em>: a drain swaps the full queue for an empty one under the lock and walks
 * the full one outside it, then hands it back as the next spare. A folding mailbox does the same with its slot
 * chain and recycles its slots, so an edge costs no allocation either.
 *
 * <p><b>In an ordered pump</b> ({@link Atchung#orderedPump()}) each queued message also carries its <em>stamp</em>: an
 * arrival number from the pump's one counter, taken under this mailbox's lock as the message is queued. A write that
 * supersedes a queued cell takes a fresh stamp, as it is relinked at the back. The pump takes each mailbox's batch
 * with {@link #take(long)} and delivers across them one message at a time with {@link #deliverNext()}, in stamp order.
 * A plain pump never stamps, and its mailboxes pay one null test for the feature.
 */
final class PumpedReg<T> extends Atchung.Reg<T> {

    private final Subscriber<T> subscriber;
    private final int capacity;
    private final Backpressure backpressure;
    private final Fold<T> fold;

    /**
     * Told when something has been queued, so that a thread parked in {@link Pump#drain(long)} can be woken.
     *
     * <p><b>Called after this mailbox's lock has been released, and that is not a tidiness preference.</b> The
     * parked thread holds the pump's monitor and reaches for this mailbox's lock to ask whether anything is
     * waiting. A publisher that signalled while still holding this lock would be taking the two in the
     * opposite order, which is the definition of a lock-ordering deadlock.
     */
    private final Runnable arrival;

    /** The ordered pump's arrival counter, or null in a plain pump, whose mailboxes stamp nothing. */
    private final AtomicLong clock;

    /** The queue, when nothing folds. Null on a folding mailbox. Guarded by the lock; swapped by each drain. */
    private ArrayDeque<T> queue;
    /**
     * The emptied queue of the last drain, waiting to become the next {@link #queue}; null while a drain is walking
     * it. A drain that finds it null — one run from inside a handler of another, or on a second thread — makes a
     * fresh one rather than share a buffer somebody is still reading. Guarded by the lock.
     */
    private ArrayDeque<T> spare;
    /**
     * The cause each queued event was published in, in step with {@link #queue}; and the spare, in step with
     * {@link #spare}. Null on a folding mailbox, whose {@link Slot}s carry their own. Guarded by the lock.
     */
    private CauseRing causes;
    private CauseRing spareCauses;
    /**
     * The stamps of an ordinary mailbox's queued events in an ordered pump, in step with {@link #queue} as
     * {@link #causes} is; and the spare. Null on a folding mailbox and in a plain pump. Guarded by the lock.
     */
    private CauseRing stamps;
    private CauseRing spareStamps;

    /*
     * An ordered pump's taken batch: what take(long) moved out of the mailbox and deliverNext() has not yet handed
     * over. Touched only by the thread that drains, outside the lock; null when nothing is taken. A batch is let go
     * (set to null) as its last message is popped, before that message's handler runs, so a drain started inside the
     * handler takes a fresh batch rather than the one being finished.
     */
    private ArrayDeque<T> taken;
    private CauseRing takenCauses;
    private CauseRing takenStamps;
    /** The taken chain of a folding mailbox: its first slot, kept to recycle the chain, and the next to deliver. */
    private Slot<T> takenFirst;
    private Slot<T> takenNext;

    /**
     * One queued write on a folding mailbox: a link in the arrival-ordered chain {@link #head} … {@link #tail}.
     * {@code cell} is null for an edge. Slots are recycled through {@link #free}, so neither an edge nor a
     * supersede allocates.
     */
    private static final class Slot<T> {
        Object cell;
        T event;
        /** The cause {@link #event} was published in; a superseding write's replaces the write it supersedes. */
        long cause;
        /** The arrival number, in an ordered pump; a superseding write's replaces the write it supersedes. */
        long stamp;
        Slot<T> prev;
        Slot<T> next;
    }

    /**
     * The queue, when something folds: the chain of surviving writes in arrival order, and {@link #cells} indexing
     * the ones that name a cell. Superseding unlinks the cell's slot and re-links it at the back, which is O(1) —
     * see {@link Fold} for why the back is the right place. Null on an ordinary mailbox. Guarded by the lock.
     */
    private final HashMap<Object, Slot<T>> cells;
    private Slot<T> head;
    private Slot<T> tail;
    /** How many slots are linked into the chain. Guarded by the lock. */
    private int slots;
    /** Recycled slots, singly linked through {@code next}; at most {@link #poolCap}. Guarded by the lock. */
    private Slot<T> free;
    private int freeCount;
    /** How many recycled slots are worth keeping: enough for a busy frame, not a burst's worth forever. */
    private final int poolCap;

    /**
     * How many {@link Backpressure#BLOCK} publishers are parked on the lock waiting for room. A drain wakes them
     * only when this is non-zero: no other policy ever waits, and a frame loop draining a mailbox nobody is
     * waiting on should not pay for a monitor notification. Guarded by the lock.
     */
    private int waiters;

    private final Object lock = new Object();
    /** How many events have been handed to the subscriber, for {@link MailboxOverflow}. Guarded by the lock. */
    private long delivered;
    /** When this mailbox was made, for an overflow that has never seen a drain. */
    private final long subscribedMillis = System.currentTimeMillis();
    /**
     * When the consumer last took a batch, or 0 if it never has. Written once per non-empty drain, not per event
     * and not on an empty poll, so it costs nothing on the path a frame loop runs every frame. Guarded by the lock.
     */
    private long lastDrainMillis;

    /**
     * The probe's names for this mailbox, built once at subscription time and null when not profiling.
     *
     * <p>A mailbox is exactly where a "driver overload" complaint turns into a number: the peak depth says
     * how far behind the consumer fell, the drop count says whether that cost anything, and the batch size
     * says how lumpy the drain is. All three are per subscription, so the label is per subscription too —
     * composing it on the enqueue path, which runs on every publish, would be the profiler paying for itself
     * out of the budget it is measuring.
     */
    private final String depthName;
    private final String dropName;
    private final String batchName;

    /**
     * This mailbox's name, as the {@code enqueue} and {@code deliver} rows begin, and null when it has none or when
     * not profiling — so the one null test on the hot path stands for both. The rows say which mailbox a message
     * reached, which the topic rows above cannot: two mailboxes on one topic count into the same names.
     */
    private final String rowName;
    /** The whole detail of this mailbox's {@code drop} row, {@code <mailbox> <policy>}; null exactly when {@link #rowName} is. */
    private final String dropDetail;
    /** The keys this mailbox takes, or null for all of them. Only ever set on a keyed topic: see Topic.keyed. */
    private final Set<?> keys;

    PumpedReg(String mailbox, Topic<T> topic, Subscriber<T> subscriber, int capacity, Backpressure backpressure,
              Fold<T> fold, Runnable arrival) {
        this(mailbox, topic, subscriber, capacity, backpressure, fold, arrival, null);
    }

    /** As the constructor above, stamping each queued message from {@code clock} when it is not null. */
    PumpedReg(String mailbox, Topic<T> topic, Subscriber<T> subscriber, int capacity, Backpressure backpressure,
              Fold<T> fold, Runnable arrival, AtomicLong clock) {
        this(mailbox, topic, subscriber, capacity, backpressure, fold, arrival, clock, null);
    }

    /**
     * As the constructor above, queueing only messages whose key is in {@code keys}, or every message when it is
     * null: a {@link Inbox}'s key filter, for a pump's mailbox. A message it does not take is never queued, so it
     * wakes nobody.
     */
    PumpedReg(String mailbox, Topic<T> topic, Subscriber<T> subscriber, int capacity, Backpressure backpressure,
              Fold<T> fold, Runnable arrival, AtomicLong clock, Set<?> keys) {
        super(topic);
        this.arrival = arrival;
        this.clock = clock;
        this.keys = keys == null ? null : Set.copyOf(keys);
        if (capacity < 1) {
            throw new IllegalArgumentException("capacity must be >= 1, was " + capacity);
        }
        this.subscriber = subscriber;
        this.backpressure = backpressure;
        this.fold = fold;
        this.capacity = backpressure == Backpressure.COALESCE_LATEST ? 1 : capacity;
        int initial = Math.min(this.capacity, 64);
        this.queue = fold == null ? new ArrayDeque<>(initial) : null;
        this.spare = fold == null ? new ArrayDeque<>(initial) : null;
        this.causes = fold == null ? new CauseRing(initial) : null;
        this.spareCauses = fold == null ? new CauseRing(initial) : null;
        this.stamps = fold == null && clock != null ? new CauseRing(initial) : null;
        this.spareStamps = fold == null && clock != null ? new CauseRing(initial) : null;
        this.cells = fold == null ? null : new HashMap<>();
        this.poolCap = Math.min(this.capacity, 1024);
        this.depthName = Probe.ON ? topic.name() + " depth" : null;
        this.dropName = Probe.ON ? topic.name() + " dropped" : null;
        this.batchName = Probe.ON ? topic.name() + " batch" : null;
        this.rowName = Probe.ON ? mailbox : null;
        this.dropDetail = rowName == null ? null : rowName + " " + backpressure.name();
    }

    @Override
    void doDeliver(T event) {
        if (keys != null && !keys.contains(topic().filterKeyOf(event))) {
            return;                                 // not a key this mailbox takes: never queued, wakes nobody
        }
        // On the publisher's thread, so this is the cause the event was published in.
        long cause = Cause.current();
        boolean queued = false;
        long stamp = 0;
        synchronized (lock) {
            Object cell = fold == null ? null : fold.cell(event);
            // A write to a cell that is already queued takes no new slot, so it can never overflow, block, or be
            // dropped for want of room. That is the whole point: a producer writing one cell a million times
            // between drains is not a producer that is outrunning anything.
            boolean supersedes = cell != null && cells.containsKey(cell);
            switch (backpressure) {
                case FAIL -> {
                    if (!supersedes && queued() >= capacity) {
                        // Outside the lock would be tidier and is wrong: the Fatal policy does not return in
                        // the default, so releasing the lock first would leave a publisher that is about to
                        // halt racing a drain that is about to succeed, and the report would name a mailbox
                        // that had just been emptied. The state described has to be the state observed.
                        // Before the fault, which in the default does not return: the refusal is the last row
                        // this mailbox writes, and a reader of the file sees which pin it happened at.
                        if (rowName != null) {
                            Probe.mark(Lane.BUS, "drop", dropDetail);
                        }
                        MailboxOverflow overflow = new MailboxOverflow(topic(), capacity, delivered,
                                subscribedMillis, lastDrainMillis);
                        Atchung.fatal().fault(overflow);
                        throw overflow;
                    }
                    stamp = enqueue(event, cell, cause);
                    queued = true;
                }
                case DROP_OLDEST -> {
                    while (!supersedes && queued() >= capacity) {
                        evictOldest();
                        // A lossy policy is a decision, and this is the line that tells you it was taken. The
                        // policy is not the bug; a policy silently firing ten thousand times is.
                        Probe.count(Lane.BUS, dropName);
                        if (rowName != null) {
                            Probe.mark(Lane.BUS, "drop", dropDetail);
                        }
                    }
                    stamp = enqueue(event, cell, cause);
                    queued = true;
                }
                case DROP_NEWEST -> {
                    if (supersedes || queued() < capacity) {
                        stamp = enqueue(event, cell, cause);
                        queued = true;
                    } else {
                        Probe.count(Lane.BUS, dropName);
                        if (rowName != null) {
                            Probe.mark(Lane.BUS, "drop", dropDetail);
                        }
                    }
                }
                case COALESCE_LATEST -> {
                    if (Probe.ON && queued() > 0) {
                        Probe.count(Lane.BUS, dropName, queued());
                        // One row per event the coalesce discards, as the counter above counts them.
                        for (int i = queued(); rowName != null && i > 0; i--) {
                            Probe.mark(Lane.BUS, "drop", dropDetail);
                        }
                    }
                    clearQueue();
                    stamp = enqueue(event, cell, cause);
                    queued = true;
                }
                case BLOCK -> {
                    boolean interrupted = false;
                    while (!supersedes && queued() >= capacity) {
                        waiters++;
                        try {
                            lock.wait();
                        } catch (InterruptedException e) {
                            interrupted = true;
                            break;
                        } finally {
                            waiters--;
                        }
                    }
                    stamp = enqueue(event, cell, cause);
                    queued = true;
                    if (interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
            // The peak of this counter is the number that matters: a mailbox whose depth averaged 2 and once
            // reached its capacity is a mailbox that was one publish away from dropping, or did.
            Probe.count(Lane.BUS, depthName, queued());
            // Which mailbox the message reached, on the publisher's thread, which says who sent it. Inside the
            // lock with the depth row, so the depth it carries is the depth this publish left.
            // In an ordered pump the row carries the stamp as well, so a log says which message arrived first.
            if (queued && rowName != null) {
                if (clock == null) {
                    Probe.mark(Lane.BUS, "enqueue", rowName, queued());
                } else {
                    Probe.mark(Lane.BUS, "enqueue", rowName, queued(), stamp);
                }
            }
        }
        // Outside the lock, deliberately: see the field. Nothing is signalled for an event that was dropped
        // rather than queued — a wake for a mailbox that is still empty is a thread woken to find out it had
        // no reason to be.
        if (queued) {
            arrival.run();
        }
    }

    /**
     * Queue {@code event}, published in {@code cause}, superseding the queued write to {@code cell} if there is one.
     * Caller holds the lock.
     *
     * <p>In an ordered pump the stamp is taken here, under the lock, and that placement is what the pump's cut-off
     * rests on: a message whose stamp a drain has read is already in its mailbox by the time the drain takes that
     * mailbox's lock. It also keeps each mailbox's stamps rising from front to back.
     *
     * @return the stamp the message was given, or 0 in a plain pump
     */
    private long enqueue(T event, Object cell, long cause) {
        long stamp = clock == null ? 0 : clock.incrementAndGet();
        if (fold == null) {
            queue.addLast(event);
            causes.addLast(cause);
            if (stamps != null) {
                stamps.addLast(stamp);
            }
            return stamp;
        }
        // Looked up again rather than taken from the caller: a BLOCK publisher may have waited since it asked, and
        // another publisher may have queued this cell in the meantime.
        Slot<T> slot = cell == null ? null : cells.get(cell);
        if (slot != null) {
            // Unlink and re-link at the back: the survivor belongs at the position of the write that survived —
            // otherwise it could sit in front of an edge that arrived between the two writes and that the unfolded
            // sequence would have ordered it after.
            unlink(slot);
        } else {
            slot = obtain();
            slot.cell = cell;
            if (cell != null) {
                cells.put(cell, slot);
            }
            slots++;
        }
        slot.event = event;
        slot.cause = cause;
        slot.stamp = stamp;
        slot.prev = tail;
        slot.next = null;
        if (tail == null) {
            head = slot;
        } else {
            tail.next = slot;
        }
        tail = slot;
        return stamp;
    }

    /** Take {@code slot} out of the chain without changing the count. Caller holds the lock. */
    private void unlink(Slot<T> slot) {
        if (slot.prev == null) {
            head = slot.next;
        } else {
            slot.prev.next = slot.next;
        }
        if (slot.next == null) {
            tail = slot.prev;
        } else {
            slot.next.prev = slot.prev;
        }
        slot.prev = null;
        slot.next = null;
    }

    /** A blank slot, recycled if one is free. Caller holds the lock. */
    private Slot<T> obtain() {
        Slot<T> slot = free;
        if (slot == null) {
            return new Slot<>();
        }
        free = slot.next;
        freeCount--;
        slot.next = null;
        return slot;
    }

    /** Return one slot, already unlinked from the chain, to the pool. Caller holds the lock. */
    private void recycle(Slot<T> slot) {
        slot.cell = null;
        slot.event = null;
        slot.cause = Cause.NONE;
        slot.prev = null;
        slot.next = null;
        if (freeCount < poolCap) {
            slot.next = free;
            free = slot;
            freeCount++;
        }
    }

    /** How many slots are in use. Caller holds the lock. */
    private int queued() {
        return fold == null ? queue.size() : slots;
    }

    /** Discard the oldest slot. Caller holds the lock. */
    private void evictOldest() {
        if (fold == null) {
            queue.pollFirst();
            causes.pollFirst();
            if (stamps != null) {
                stamps.pollFirst();
            }
            return;
        }
        Slot<T> oldest = head;
        if (oldest == null) {
            return;
        }
        unlink(oldest);
        if (oldest.cell != null) {
            cells.remove(oldest.cell);
        }
        slots--;
        recycle(oldest);
    }

    /** Caller holds the lock. */
    private void clearQueue() {
        if (fold == null) {
            queue.clear();
            causes.clear();
            if (stamps != null) {
                stamps.clear();
            }
            return;
        }
        Slot<T> slot = head;
        head = null;
        tail = null;
        slots = 0;
        cells.clear();
        while (slot != null) {
            Slot<T> next = slot.next;
            recycle(slot);
            slot = next;
        }
    }

    /**
     * Deliver every currently-queued event to the subscriber, on the calling thread. Events that
     * arrive after the batch is taken wait for the next drain. Handlers run outside the lock, so
     * publishers are never blocked by a running handler.
     *
     * <p>The batch is taken by swapping buffers, not by copying them: under the lock the full queue (or, folding,
     * the whole slot chain) is detached and an empty one put in its place, and the detached batch then belongs to
     * this call alone. A handler that publishes queues into the fresh buffer; a handler that drains again takes
     * that fresh buffer as its own batch and, finding no spare, makes one. If a handler throws, the rest of its
     * batch is discarded, as it always was, and the buffer is still recycled.
     *
     * @return the number of events delivered
     */
    int drain() {
        ArrayDeque<T> batch = null;
        CauseRing batchCauses = null;
        Slot<T> first = null;
        int count;
        synchronized (lock) {
            count = queued();
            if (count == 0) {
                return 0;
            }
            if (fold == null) {
                batch = queue;
                batchCauses = causes;
                ArrayDeque<T> next = spare;
                queue = next != null ? next : new ArrayDeque<>(Math.min(capacity, 64));
                // The spares are set and taken together, so the cause ring is there exactly when the queue is.
                causes = next != null ? spareCauses : new CauseRing(Math.min(capacity, 64));
                spare = null;
                spareCauses = null;
            } else {
                first = head;
                head = null;
                tail = null;
                slots = 0;
                cells.clear();
            }
            delivered += count;
            lastDrainMillis = System.currentTimeMillis();
            if (waiters > 0) {
                lock.notifyAll(); // wake the BLOCK publishers waiting on space; nobody else ever waits here
            }
        }
        Probe.count(Lane.BUS, batchName, count);
        if (rowName != null) {
            Probe.mark(Lane.BUS, "deliver", rowName, count);
        }
        if (fold == null) {
            deliverQueue(batch, batchCauses);
        } else {
            deliverChain(first);
        }
        return count;
    }

    /**
     * Walk a detached queue, each event's handler inside the cause it was published in, then offer the queue and its
     * causes back as the next spares. The drainer's own cause is put back at the end, however the walk ends. Runs
     * outside the lock.
     */
    private void deliverQueue(ArrayDeque<T> batch, CauseRing batchCauses) {
        long drainer = Cause.current();
        try {
            // pollFirst rather than an iterator: an iterator is an allocation per drain, and an ArrayDeque holds
            // no nulls, so null is the end.
            T event;
            while ((event = batch.pollFirst()) != null) {
                Cause.enter(batchCauses.pollFirst());
                subscriber.on(event);
            }
        } finally {
            Cause.exit(drainer);
            batch.clear();
            batchCauses.clear();
            synchronized (lock) {
                if (spare == null) {
                    spare = batch;
                    spareCauses = batchCauses;
                }
            }
        }
    }

    /**
     * Walk a detached slot chain, each handler inside its slot's cause, then return its slots to the pool and put the
     * drainer's own cause back. Runs outside the lock; the chain is blanked
     * and cut to the pool's size here too, so that the lock is held only for the O(1) splice.
     */
    private void deliverChain(Slot<T> first) {
        long drainer = Cause.current();
        try {
            for (Slot<T> slot = first; slot != null; slot = slot.next) {
                Cause.enter(slot.cause);
                subscriber.on(slot.event);
            }
        } finally {
            Cause.exit(drainer);
            Slot<T> last = null;
            int kept = 0;
            for (Slot<T> slot = first; slot != null; ) {
                Slot<T> next = slot.next;
                slot.cell = null;
                slot.event = null;
                slot.cause = Cause.NONE;
                slot.prev = null;
                if (kept < poolCap) {
                    last = slot;
                    kept++;
                } else {
                    last.next = null;
                    break;
                }
                slot = next;
            }
            if (last != null) {
                synchronized (lock) {
                    if (freeCount < poolCap) {
                        last.next = free;
                        free = first;
                        freeCount += kept;
                    }
                }
            }
        }
    }

    /** @return whether any event is currently queued (non-draining). */
    boolean hasQueued() {
        synchronized (lock) {
            return queued() > 0;
        }
    }

    // --- an ordered pump's drain ----------------------------------------------------------------------------

    /**
     * Move every queued message stamped at or below {@code limit} out of the mailbox into the taken batch, under the
     * lock, and leave the rest queued for a later drain. Only called when nothing is taken. The usual case, where
     * everything queued is at or below the limit, is the plain drain's swap; a mailbox holding something newer than
     * the limit moves its older prefix across one message at a time, which allocates nothing either.
     *
     * @return how many were taken
     */
    int take(long limit) {
        int count = 0;
        synchronized (lock) {
            if (queued() == 0) {
                return 0;
            }
            if (fold == null) {
                ArrayDeque<T> q;
                CauseRing c;
                CauseRing s;
                if (spare != null) {
                    q = spare;
                    c = spareCauses;
                    s = spareStamps;
                    spare = null;
                    spareCauses = null;
                    spareStamps = null;
                } else {
                    int initial = Math.min(capacity, 64);
                    q = new ArrayDeque<>(initial);
                    c = new CauseRing(initial);
                    s = new CauseRing(initial);
                }
                if (stamps.peekLast() <= limit) {
                    // All of it: swap, and the fresh buffers become the queue.
                    taken = queue;
                    takenCauses = causes;
                    takenStamps = stamps;
                    queue = q;
                    causes = c;
                    stamps = s;
                    count = taken.size();
                } else {
                    while (stamps.size() > 0 && stamps.peekFirst() <= limit) {
                        q.addLast(queue.pollFirst());
                        c.addLast(causes.pollFirst());
                        s.addLast(stamps.pollFirst());
                        count++;
                    }
                    if (count == 0) {
                        spare = q;
                        spareCauses = c;
                        spareStamps = s;
                        return 0;
                    }
                    taken = q;
                    takenCauses = c;
                    takenStamps = s;
                }
            } else {
                Slot<T> first = head;
                if (tail.stamp <= limit) {
                    count = slots;
                    head = null;
                    tail = null;
                    slots = 0;
                    cells.clear();
                } else {
                    Slot<T> last = null;
                    Slot<T> slot = head;
                    while (slot.stamp <= limit) {
                        if (slot.cell != null) {
                            cells.remove(slot.cell);
                        }
                        last = slot;
                        slot = slot.next;
                        count++;
                    }
                    if (count == 0) {
                        return 0;
                    }
                    last.next = null;
                    slot.prev = null;
                    head = slot;
                    slots -= count;
                }
                takenFirst = first;
                takenNext = first;
            }
            delivered += count;
            lastDrainMillis = System.currentTimeMillis();
            if (waiters > 0) {
                lock.notifyAll(); // as in drain(): room was made for BLOCK publishers
            }
        }
        Probe.count(Lane.BUS, batchName, count);
        return count;
    }

    /** The stamp of the next taken message, or {@link Long#MAX_VALUE} when nothing taken is left. Drain thread only. */
    long nextStamp() {
        if (fold == null) {
            return taken == null ? Long.MAX_VALUE : takenStamps.peekFirst();
        }
        return takenNext == null ? Long.MAX_VALUE : takenNext.stamp;
    }

    /**
     * Hand the next taken message to the subscriber, inside the cause it was published in; only when
     * {@link #nextStamp()} found one. The message leaves the taken batch before its handler runs, so a handler asking
     * {@link #hasQueued(Object, boolean)} does not find itself, and the batch is let go with its last message so a
     * drain begun inside that handler starts a fresh one. The caller puts the drainer's cause back.
     */
    void deliverNext() {
        if (fold == null) {
            ArrayDeque<T> batch = taken;
            CauseRing batchCauses = takenCauses;
            CauseRing batchStamps = takenStamps;
            T event = batch.pollFirst();
            long cause = batchCauses.pollFirst();
            long stamp = batchStamps.pollFirst();
            boolean last = batch.isEmpty();
            if (last) {
                taken = null;
                takenCauses = null;
                takenStamps = null;
            }
            try {
                Cause.enter(cause);   // first, so the deliver row is in the cause it delivers, not the last one's
                if (rowName != null) {
                    Probe.mark(Lane.BUS, "deliver", rowName, 1, stamp);
                }
                subscriber.on(event);
            } finally {
                if (last) {
                    offerSpare(batch, batchCauses, batchStamps);
                }
            }
            return;
        }
        Slot<T> slot = takenNext;
        takenNext = slot.next;
        Slot<T> chain = null;
        if (takenNext == null) {
            chain = takenFirst;
            takenFirst = null;
        }
        try {
            Cause.enter(slot.cause);   // first, as above
            if (rowName != null) {
                Probe.mark(Lane.BUS, "deliver", rowName, 1, slot.stamp);
            }
            subscriber.on(slot.event);
        } finally {
            if (chain != null) {
                recycleChain(chain);
            }
        }
    }

    /**
     * Discard what is left of the taken batch: its handler threw, and as in a plain drain the rest of the throwing
     * mailbox's batch goes with it. Drain thread only.
     */
    void dropTaken() {
        if (fold == null) {
            if (taken != null) {
                ArrayDeque<T> batch = taken;
                CauseRing batchCauses = takenCauses;
                CauseRing batchStamps = takenStamps;
                taken = null;
                takenCauses = null;
                takenStamps = null;
                offerSpare(batch, batchCauses, batchStamps);
            }
            return;
        }
        Slot<T> chain = takenFirst;
        takenFirst = null;
        takenNext = null;
        if (chain != null) {
            recycleChain(chain);
        }
    }

    /** Clear a finished batch's buffers and keep them as the next spares, unless a spare is already kept. */
    private void offerSpare(ArrayDeque<T> batch, CauseRing batchCauses, CauseRing batchStamps) {
        batch.clear();
        batchCauses.clear();
        batchStamps.clear();
        synchronized (lock) {
            if (spare == null) {
                spare = batch;
                spareCauses = batchCauses;
                spareStamps = batchStamps;
            }
        }
    }

    /** Return a whole detached chain to the pool, blanked, as {@link #deliverChain} does after its walk. */
    private void recycleChain(Slot<T> first) {
        Slot<T> last = null;
        int kept = 0;
        for (Slot<T> slot = first; slot != null; ) {
            Slot<T> next = slot.next;
            slot.cell = null;
            slot.event = null;
            slot.cause = Cause.NONE;
            slot.stamp = 0;
            slot.prev = null;
            if (kept < poolCap) {
                last = slot;
                kept++;
            } else {
                last.next = null;
                break;
            }
            slot = next;
        }
        if (last != null) {
            synchronized (lock) {
                if (freeCount < poolCap) {
                    last.next = free;
                    free = first;
                    freeCount += kept;
                }
            }
        }
    }

    // --- the queued questions ----------------------------------------------------------------------------------

    /**
     * Whether a message is waiting: queued in the mailbox, or, asked on the thread draining an ordered pump, taken
     * into its batch and not yet delivered. One lock acquisition, no allocation.
     *
     * @param drainThread whether the caller is the thread draining this mailbox's ordered pump right now, so that the
     *                    taken batch, which only that thread touches, may be read
     */
    boolean hasQueued(boolean drainThread) {
        synchronized (lock) {
            if (queued() > 0) {
                return true;
            }
        }
        if (!drainThread) {
            return false;
        }
        return fold == null ? taken != null : takenNext != null;
    }

    /**
     * Whether a write to {@code cell} is waiting, in the mailbox or, on the draining thread, in an ordered pump's taken
     * batch. One lock acquisition and no allocation; the taken batch is walked by its links, and at most one message
     * per cell is in it.
     */
    boolean hasQueued(Object cell, boolean drainThread) {
        if (fold == null) {
            throw new IllegalArgumentException("mailbox on '" + topic().name()
                    + "' has no Fold, so nothing in it is queued for a cell; ask whether any is queued");
        }
        if (cell == null) {
            throw new IllegalArgumentException("an edge names no cell; ask whether any is queued");
        }
        synchronized (lock) {
            if (cells.containsKey(cell)) {
                return true;
            }
        }
        if (drainThread) {
            for (Slot<T> slot = takenNext; slot != null; slot = slot.next) {
                if (cell.equals(slot.cell)) {
                    return true;
                }
            }
        }
        return false;
    }
}
