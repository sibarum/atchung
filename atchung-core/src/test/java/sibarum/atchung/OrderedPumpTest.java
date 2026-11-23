package sibarum.atchung;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * An ordered pump: messages are heard in the order they arrived across the pump's mailboxes, not mailbox by mailbox.
 *
 * <p>The load-bearing test is {@link #aMessageQueuedJustAfterItsMailboxWasTakenIsNotOvertaken}: the drain takes its
 * mailboxes one after another, and without the cut-off a message queued in one just after it was taken would be
 * overtaken by a later one in a mailbox taken after it. The rest hold that everything a plain pump does — folding,
 * each backpressure policy, the overflow fault, the timed drain and its wake — is the same here.
 */
class OrderedPumpTest {

    /** A write of {@code value} to {@code cell}, or, with a null cell, an edge. */
    private record Write(String cell, String value) {
    }

    private static final Topic<String> A = Topic.of("ordered.a", String.class);
    private static final Topic<String> B = Topic.of("ordered.b", String.class);
    private static final Topic<String> C = Topic.of("ordered.c", String.class);
    private static final Topic<Write> STATE = Topic.of("ordered.state", Write.class);
    private static final Fold<Write> BY_CELL = Write::cell;
    /** Folds a string by its first letter, so {@code "b1"} and {@code "c1"} are different cells. */
    private static final Fold<String> BY_LETTER = s -> s.substring(0, 1);

    private Fatal previous;

    @BeforeEach
    void substituteTheFatalPolicy() {
        previous = Atchung.fatal();
        Atchung.onFatal(Fatal.THROW);
    }

    @AfterEach
    void restoreIt() {
        Atchung.onFatal(previous);
    }

    @Test
    void aPlainPumpDeliversMailboxByMailboxAndAnOrderedOneByArrival() {
        for (boolean ordered : new boolean[] {false, true}) {
            Atchung bus = Atchung.create();
            Pump pump = ordered ? bus.orderedPump() : bus.pump();
            assertEquals(ordered, pump.isOrdered());
            List<String> heard = new ArrayList<>();
            pump.subscribe(A, heard::add, 16);
            pump.subscribe(B, heard::add, 16);
            pump.subscribe(C, heard::add, 16);

            bus.publish(C, "c1");
            bus.publish(B, "b1");
            bus.publish(A, "a1");
            bus.publish(C, "c2");
            bus.publish(A, "a2");
            assertEquals(5, pump.drain());

            if (ordered) {
                assertEquals(List.of("c1", "b1", "a1", "c2", "a2"), heard, "arrival order, across topics");
            } else {
                assertEquals(List.of("a1", "a2", "b1", "c1", "c2"), heard, "subscription order: frozen behaviour");
            }
        }
    }

    @Test
    void aMessageQueuedJustAfterItsMailboxWasTakenIsNotOvertaken() {
        // B plain, then B folding: the cut-off splits an ArrayDeque in one and a slot chain in the other.
        for (boolean folding : new boolean[] {false, true}) {
            Atchung bus = Atchung.create();
            Pump pump = bus.orderedPump();
            List<String> heard = new ArrayList<>();
            pump.subscribe(A, heard::add, 16);                                       // taken first
            pump.subscribe(B, heard::add, 16, Backpressure.FAIL, folding ? BY_LETTER : null);

            bus.publish(A, "a1");       // stamp 1
            bus.publish(B, "b1");       // stamp 2: the drain will read 2
            boolean[] once = {false};
            pump.afterTake = () -> {
                if (!once[0]) {
                    // A has been taken and B not yet: the window the cut-off is for.
                    once[0] = true;
                    bus.publish(A, "a2");   // stamp 3, into A after A was taken
                    bus.publish(B, "x2");   // stamp 4, into B before B is taken
                }
            };

            assertEquals(2, pump.drain(), "only what was stamped by the time the counter was read");
            assertEquals(List.of("a1", "b1"), heard);
            pump.afterTake = null;

            assertEquals(2, pump.drain());
            assertEquals(List.of("a1", "b1", "a2", "x2"), heard,
                    "x2 arrived after a2 and must not overtake it" + (folding ? " (folding)" : ""));
        }
    }

    @Test
    void aSupersedingWriteTakesTheNewerStamp() {
        for (boolean ordered : new boolean[] {false, true}) {
            Atchung bus = Atchung.create();
            Pump pump = ordered ? bus.orderedPump() : bus.pump();
            List<String> heard = new ArrayList<>();
            pump.subscribe(STATE, w -> heard.add(w.cell() + "=" + w.value()), 16, Backpressure.FAIL, BY_CELL);
            pump.subscribe(A, heard::add, 16);

            bus.publish(STATE, new Write("palette", "old"));
            bus.publish(A, "render");
            bus.publish(STATE, new Write("palette", "new"));
            pump.drain();

            if (ordered) {
                assertEquals(List.of("render", "palette=new"), heard,
                        "the surviving write sits where it arrived, after the edge between the two writes");
            } else {
                assertEquals(List.of("palette=new", "render"), heard);
            }
        }
    }

    @Test
    void anEdgeInAFoldingMailboxKeepsItsPlaceAmongTheCells() {
        Atchung bus = Atchung.create();
        Pump pump = bus.orderedPump();
        List<String> heard = new ArrayList<>();
        pump.subscribe(STATE, w -> heard.add(w.value()), 16, Backpressure.FAIL, BY_CELL);
        pump.subscribe(A, heard::add, 16);

        bus.publish(STATE, new Write(null, "edge1"));
        bus.publish(A, "a1");
        bus.publish(STATE, new Write("x", "x1"));
        bus.publish(A, "a2");
        bus.publish(STATE, new Write(null, "edge2"));
        pump.drain();

        assertEquals(List.of("edge1", "a1", "x1", "a2", "edge2"), heard);
    }

    @Test
    void dropOldestKeepsTheStampsInStepWithTheQueue() {
        Atchung bus = Atchung.create();
        Pump pump = bus.orderedPump();
        List<String> heard = new ArrayList<>();
        pump.subscribe(A, heard::add, 2, Backpressure.DROP_OLDEST);
        pump.subscribe(B, heard::add, 16);

        bus.publish(A, "a1");
        bus.publish(B, "b1");
        bus.publish(A, "a2");
        bus.publish(A, "a3");      // evicts a1, and a1's stamp with it
        pump.drain();

        assertEquals(List.of("b1", "a2", "a3"), heard);
    }

    @Test
    void dropNewestAndCoalesceLatestWorkAsOnAPlainPump() {
        Atchung bus = Atchung.create();
        Pump pump = bus.orderedPump();
        List<String> heard = new ArrayList<>();
        pump.subscribe(A, heard::add, 1, Backpressure.DROP_NEWEST);
        pump.subscribe(B, heard::add, 1, Backpressure.COALESCE_LATEST);

        bus.publish(B, "b1");
        bus.publish(A, "a1");
        bus.publish(A, "a2");      // dropped: A is full
        bus.publish(B, "b2");      // replaces b1, with b2's stamp
        pump.drain();

        assertEquals(List.of("a1", "b2"), heard);
    }

    @Test
    void anOverflowFaultsAsOnAPlainPump() {
        Atchung bus = Atchung.create();
        Pump pump = bus.orderedPump();
        pump.subscribe(A, e -> { }, 2);

        bus.publish(A, "a1");
        bus.publish(A, "a2");
        MailboxOverflow overflow = assertThrows(MailboxOverflow.class, () -> bus.publish(A, "a3"));
        assertEquals(A, overflow.topic());
    }

    @Test
    void aBlockedPublisherIsLetThroughByTheTake() throws Exception {
        Atchung bus = Atchung.create();
        Pump pump = bus.orderedPump();
        List<String> heard = new ArrayList<>();
        pump.subscribe(A, heard::add, 1, Backpressure.BLOCK);

        bus.publish(A, "a1");
        CountDownLatch sent = new CountDownLatch(1);
        Thread publisher = new Thread(() -> {
            bus.publish(A, "a2");      // blocks until the drain makes room
            sent.countDown();
        });
        publisher.start();
        while (publisher.getState() != Thread.State.WAITING) {
            Thread.onSpinWait();
        }

        pump.drain();
        assertTrue(sent.await(5, TimeUnit.SECONDS), "the take made room and woke the publisher");
        pump.drain();
        assertEquals(List.of("a1", "a2"), heard);
    }

    @Test
    void aTimedDrainParksUntilSomethingArrivesAndWakeEndsIt() throws Exception {
        Atchung bus = Atchung.create();
        Pump pump = bus.orderedPump();
        List<String> heard = new ArrayList<>();
        pump.subscribe(A, heard::add, 16);
        pump.subscribe(B, heard::add, 16);

        Thread publisher = new Thread(() -> {
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                return;
            }
            bus.publish(B, "b1");
            bus.publish(A, "a1");
        });
        publisher.start();
        int delivered = 0;
        while (delivered < 2) {
            delivered += pump.drain(TimeUnit.SECONDS.toNanos(10));
        }
        publisher.join();
        assertEquals(List.of("b1", "a1"), heard);

        Thread waker = new Thread(() -> {
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                return;
            }
            pump.wake();
        });
        long start = System.nanoTime();
        waker.start();
        assertEquals(0, pump.drain(TimeUnit.SECONDS.toNanos(30)));
        assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(20), "woken, not timed out");
        waker.join();
    }

    @Test
    void whatAHandlerPublishesWaitsForTheNextDrain() {
        Atchung bus = Atchung.create();
        Pump pump = bus.orderedPump();
        List<String> heard = new ArrayList<>();
        pump.subscribe(A, s -> {
            heard.add(s);
            bus.publish(B, "b-from-" + s);
        }, 16);
        pump.subscribe(B, heard::add, 16);

        bus.publish(A, "a1");
        bus.publish(B, "b1");
        assertEquals(2, pump.drain());
        assertEquals(List.of("a1", "b1"), heard);
        assertEquals(1, pump.drain());
        assertEquals(List.of("a1", "b1", "b-from-a1"), heard);
    }

    @Test
    void aDrainStartedInsideAHandlerCarriesOnInOrder() {
        Atchung bus = Atchung.create();
        Pump pump = bus.orderedPump();
        List<String> heard = new ArrayList<>();
        pump.subscribe(A, s -> {
            heard.add(s);
            if (s.equals("a1")) {
                pump.drain();
            }
        }, 16);
        pump.subscribe(B, heard::add, 16);

        bus.publish(A, "a1");
        bus.publish(B, "b1");
        bus.publish(A, "a2");
        bus.publish(B, "b2");
        pump.drain();

        assertEquals(List.of("a1", "b1", "a2", "b2"), heard);
        assertFalse(pump.hasPending());
    }

    @Test
    void aLimitedDrainLeavesTheRestForTheNextInArrivalOrder() {
        Atchung bus = Atchung.create();
        Pump pump = bus.orderedPump();
        List<String> heard = new ArrayList<>();
        pump.subscribe(A, heard::add, 16);
        pump.subscribe(B, heard::add, 16);

        bus.publish(A, "a1");
        bus.publish(B, "b1");
        bus.publish(A, "a2");
        assertEquals(2, pump.drain(2));
        assertEquals(List.of("a1", "b1"), heard);

        bus.publish(B, "b2");       // after a2, which was taken by the first drain and left
        bus.publish(A, "a3");
        assertEquals(2, pump.drain(2));
        assertEquals(List.of("a1", "b1", "a2", "b2"), heard, "the left one first, then what came after");
        assertEquals(1, pump.drain(2));
        assertEquals(List.of("a1", "b1", "a2", "b2", "a3"), heard);
        assertEquals(0, pump.drain(2));
    }

    @Test
    void aHandlerAsksAboutWhatALimitedDrainLeftTaken() {
        Atchung bus = Atchung.create();
        Pump pump = bus.orderedPump();
        List<Boolean> asked = new ArrayList<>();
        Subscription[] a = new Subscription[1];
        a[0] = pump.subscribe(A, s -> asked.add(pump.hasQueued(a[0])), 16);

        bus.publish(A, "a1");
        bus.publish(A, "a2");
        assertEquals(1, pump.drain(1));
        assertEquals(1, pump.drain(1));
        assertEquals(List.of(true, false), asked, "a2, left taken, still waits as a1's handler sees it");
    }

    @Test
    void aTimedLimitedDrainDeliversWhatWasLeftWithoutParking() {
        Atchung bus = Atchung.create();
        Pump pump = bus.orderedPump();
        List<String> heard = new ArrayList<>();
        pump.subscribe(A, heard::add, 16);
        bus.publish(A, "a1");
        bus.publish(A, "a2");
        assertEquals(1, pump.drain(TimeUnit.SECONDS.toNanos(5), 1));
        long start = System.nanoTime();
        assertEquals(1, pump.drain(TimeUnit.SECONDS.toNanos(5), 1));
        assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(1), "the left one, at once");
        assertEquals(List.of("a1", "a2"), heard);
    }

    @Test
    void aLimitIsAnOrderedPumpsAndAtLeastOne() {
        Atchung bus = Atchung.create();
        assertThrows(IllegalStateException.class, () -> bus.pump().drain(1));
        assertThrows(IllegalArgumentException.class, () -> bus.orderedPump().drain(0));
    }

    @Test
    void aThrowingHandlerLosesTheRestOfItsOwnBatchAndNoOtherMailboxs() {
        for (boolean ordered : new boolean[] {false, true}) {
            Atchung bus = Atchung.create();
            Pump pump = ordered ? bus.orderedPump() : bus.pump();
            List<String> heard = new ArrayList<>();
            pump.subscribe(A, s -> {
                if (s.equals("a1")) {
                    throw new IllegalStateException("boom");
                }
                heard.add(s);
            }, 16);
            pump.subscribe(B, heard::add, 16);

            bus.publish(A, "a1");
            bus.publish(B, "b1");
            bus.publish(A, "a2");
            bus.publish(B, "b2");
            assertThrows(IllegalStateException.class, pump::drain);
            pump.drain();

            assertEquals(List.of("b1", "b2"), heard, ordered ? "ordered" : "plain");
        }
    }

    @Test
    void aClosedMailboxIsNoLongerDrained() {
        Atchung bus = Atchung.create();
        Pump pump = bus.orderedPump();
        List<String> heard = new ArrayList<>();
        Subscription a = pump.subscribe(A, heard::add, 16);
        pump.subscribe(B, heard::add, 16);

        bus.publish(A, "a1");
        a.close();
        bus.publish(A, "a2");
        bus.publish(B, "b1");
        pump.drain();

        assertEquals(List.of("b1"), heard, "as on a plain pump, a closed mailbox is not drained again");
    }

    @Test
    void manyPublishersStillDeliverEveryMessageEachInItsPublishersOrder() throws Exception {
        Atchung bus = Atchung.create();
        Pump pump = bus.orderedPump();
        List<String> heard = new ArrayList<>();
        pump.subscribe(A, heard::add, 1 << 16);
        pump.subscribe(B, heard::add, 1 << 16);
        pump.subscribe(C, heard::add, 1 << 16);

        int each = 5_000;
        Topic<?>[] topics = {A, B, C};
        Thread[] publishers = new Thread[3];
        for (int p = 0; p < publishers.length; p++) {
            int id = p;
            publishers[p] = new Thread(() -> {
                for (int i = 0; i < each; i++) {
                    // Each publisher alternates topics, so its own order crosses mailboxes.
                    @SuppressWarnings("unchecked")
                    Topic<String> t = (Topic<String>) topics[i % 3];
                    bus.publish(t, id + ":" + i);
                }
            });
            publishers[p].start();
        }
        boolean done = false;
        while (!done) {
            pump.drain();
            done = true;
            for (Thread t : publishers) {
                done &= !t.isAlive();
            }
        }
        pump.drain();

        assertEquals(3 * each, heard.size());
        int[] next = new int[3];
        for (String s : heard) {
            int id = s.charAt(0) - '0';
            int i = Integer.parseInt(s.substring(2));
            assertEquals(next[id], i, "publisher " + id + "'s messages out of order across topics");
            next[id]++;
        }
    }
}
