package sibarum.atchung;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The question a long delivery asks between its steps: <i>is a message waiting for this key</i> (a state topic, whose
 * newer write makes the one in hand stale), or <i>is any waiting</i> (a stop on an edge topic). Asked of one
 * subscription, not the whole pump, so an unrelated message never answers it.
 */
class QueuedQuestionTest {

    /** A render request for a document; a newer one for the same document supersedes it. */
    private record Render(String document, int version) {
    }

    private record Stop(String document) {
    }

    private static final Topic<Render> RENDER = Topic.of("queued.render", Render.class);
    private static final Topic<Stop> STOP = Topic.of("queued.stop", Stop.class);
    private static final Topic<String> SETTING = Topic.of("queued.setting", String.class);
    private static final Fold<Render> BY_DOCUMENT = Render::document;
    private static final Fold<Stop> STOP_BY_DOCUMENT = Stop::document;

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
    void aQueuedWriteForTheKeyIsSeenAndOneForAnotherKeyIsNot() {
        for (boolean ordered : new boolean[] {false, true}) {
            Atchung bus = Atchung.create();
            Pump pump = ordered ? bus.orderedPump() : bus.pump();
            Subscription render = pump.subscribe(RENDER, r -> { }, 16, Backpressure.FAIL, BY_DOCUMENT);

            assertFalse(pump.hasQueued(render, "a"));
            assertFalse(pump.hasQueued(render));
            bus.publish(RENDER, new Render("b", 1));
            assertFalse(pump.hasQueued(render, "a"), "a request for b does not supersede a's");
            assertTrue(pump.hasQueued(render, "b"));
            assertTrue(pump.hasQueued(render));
            pump.drain();
            assertFalse(pump.hasQueued(render, "b"));
            assertFalse(pump.hasQueued(render));
        }
    }

    @Test
    void aRunningDeliveryLearnsItHasBeenSupersededAndNotByAnythingElse() {
        for (boolean ordered : new boolean[] {false, true}) {
            Atchung bus = Atchung.create();
            Pump pump = ordered ? bus.orderedPump() : bus.pump();
            List<String> log = new ArrayList<>();
            Subscription[] render = new Subscription[1];
            render[0] = pump.subscribe(RENDER, r -> {
                // The delivery in progress is not "queued": it was handed over before its handler ran.
                log.add("render " + r.document() + r.version()
                        + " superseded=" + pump.hasQueued(render[0], r.document()));
                if (r.version() == 1 && r.document().equals("a")) {
                    bus.publish(SETTING, "dark");                    // unrelated: must not supersede
                    log.add("after setting superseded=" + pump.hasQueued(render[0], "a"));
                    bus.publish(RENDER, new Render("b", 1));         // another key: must not supersede
                    log.add("after b superseded=" + pump.hasQueued(render[0], "a"));
                    bus.publish(RENDER, new Render("a", 2));         // newer for this key: supersedes
                    log.add("after a2 superseded=" + pump.hasQueued(render[0], "a"));
                }
            }, 16, Backpressure.FAIL, BY_DOCUMENT);
            pump.subscribe(SETTING, s -> { }, 16);

            bus.publish(RENDER, new Render("a", 1));
            pump.drain();
            pump.drain();

            assertEquals(List.of(
                    "render a1 superseded=false",
                    "after setting superseded=false",
                    "after b superseded=false",
                    "after a2 superseded=true",
                    "render b1 superseded=false",
                    "render a2 superseded=false"), log, ordered ? "ordered" : "plain");
        }
    }

    @Test
    void aStopTakenIntoAnOrderedDrainButNotYetDeliveredStillCounts() {
        // Render(a) and Stop(a) arrive together; the ordered drain takes both before delivering either, so the stop
        // is out of its mailbox while Render(a) runs. It is still waiting, as far as the render can tell.
        Atchung bus = Atchung.create();
        Pump pump = bus.orderedPump();
        List<String> log = new ArrayList<>();
        Subscription[] stop = new Subscription[1];
        Subscription edges = pump.subscribe(SETTING, s -> { }, 16);
        pump.subscribe(RENDER, r -> {
            log.add("stop a waiting=" + pump.hasQueued(stop[0], r.document()));
            log.add("stop b waiting=" + pump.hasQueued(stop[0], "b"));
            log.add("any stop waiting=" + pump.hasQueued(stop[0]));
            log.add("any setting waiting=" + pump.hasQueued(edges));
        }, 16, Backpressure.FAIL, BY_DOCUMENT);
        stop[0] = pump.subscribe(STOP, s -> log.add("stopped " + s.document()), 16, Backpressure.FAIL,
                STOP_BY_DOCUMENT);

        bus.publish(RENDER, new Render("a", 1));
        bus.publish(STOP, new Stop("a"));
        bus.publish(SETTING, "dark");
        pump.drain();

        assertEquals(List.of(
                "stop a waiting=true",
                "stop b waiting=false",
                "any stop waiting=true",
                "any setting waiting=true",
                "stopped a"), log);
        assertFalse(pump.hasQueued(stop[0], "a"));
        assertFalse(pump.hasQueued(stop[0]));
        assertFalse(pump.hasQueued(edges));
    }

    @Test
    void anotherThreadIsAnsweredFromTheMailboxAlone() throws Exception {
        Atchung bus = Atchung.create();
        Pump pump = bus.orderedPump();
        Subscription[] stop = new Subscription[1];
        AtomicBoolean fromElsewhere = new AtomicBoolean(true);
        pump.subscribe(RENDER, r -> {
            Thread t = new Thread(() -> fromElsewhere.set(pump.hasQueued(stop[0], "a")));
            t.start();
            try {
                t.join();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }, 16, Backpressure.FAIL, BY_DOCUMENT);
        stop[0] = pump.subscribe(STOP, s -> { }, 16, Backpressure.FAIL, STOP_BY_DOCUMENT);

        bus.publish(RENDER, new Render("a", 1));
        bus.publish(STOP, new Stop("a"));
        pump.drain();

        assertFalse(fromElsewhere.get(), "the taken batch belongs to the draining thread, so another is not shown it");
    }

    @Test
    void askingWrongIsRefused() {
        Atchung bus = Atchung.create();
        Pump pump = bus.orderedPump();
        Subscription edges = pump.subscribe(SETTING, s -> { }, 16);
        Subscription render = pump.subscribe(RENDER, r -> { }, 16, Backpressure.FAIL, BY_DOCUMENT);
        Subscription elsewhere = bus.pump().subscribe(SETTING, s -> { }, 16);
        Subscription inline = bus.subscribe(SETTING, s -> { });

        assertThrows(IllegalArgumentException.class, () -> pump.hasQueued(edges, "a"), "no fold, no cells");
        assertThrows(IllegalArgumentException.class, () -> pump.hasQueued(render, null), "an edge names no cell");
        assertThrows(IllegalArgumentException.class, () -> pump.hasQueued(elsewhere), "another pump's");
        assertThrows(IllegalArgumentException.class, () -> pump.hasQueued(inline), "not pumped at all");
    }
}
