package sibarum.atchung;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * A pump's mailbox filtered by key, as an inbox's is: a message whose key the mailbox does not take is never queued,
 * so it neither takes a slot nor wakes the pump's thread. Found by vexelray-runtime's daemons, whose
 * {@code @Subscribe(key = ...)} reached nothing that filtered.
 */
class PumpKeysTest {

    private record Wake(String step) {
    }

    private static final Topic<Wake> WAKE = Topic.state("keys.wake", Wake.class, Wake::step);
    private static final Topic<String> EDGE = Topic.edge("keys.edge", String.class);

    @Test
    void aMailboxTakesOnlyItsKeysAndIsWokenOnlyForThem() {
        Atchung bus = Atchung.create();
        Pump pump = bus.pump();
        List<String> heard = new ArrayList<>();
        pump.subscribe("sequencer", WAKE, w -> heard.add(w.step()), 4, Backpressure.FAIL, w -> w.step(),
                Set.of("sequencer"));

        for (int i = 0; i < 100; i++) {
            bus.publish(WAKE, new Wake("compactor"));        // more than the mailbox holds: never queued at all
        }
        assertFalse(pump.hasPending(), "another key is never queued, so it wakes nobody");
        bus.publish(WAKE, new Wake("sequencer"));
        bus.publish(WAKE, new Wake("sequencer"));
        assertEquals(1, pump.drain(), "its own key, collapsed as a state is");
        assertEquals(List.of("sequencer"), heard);
    }

    @Test
    void anEdgeWithNoKeyCannotBeFiltered() {
        Pump pump = Atchung.create().pump();
        assertThrows(IllegalArgumentException.class, () -> pump.subscribe("m", EDGE, s -> { }, 4,
                Backpressure.FAIL, null, Set.of("x")));
    }
}
