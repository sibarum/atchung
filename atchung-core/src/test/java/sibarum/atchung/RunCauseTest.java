package sibarum.atchung;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import sibarum.probe.Cause;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/**
 * A chain whose runs are causes ({@link Chain.Builder#runsAreCauses}): every step of a run works in the run's own
 * cause, whatever message delivered it, so what the step sends, commits or makes another part do carries the run
 * (vexelray-framework's {@code docs/plans/flows-first.md}, P2: a run is a cause).
 */
class RunCauseTest {

    record Answer(String said) {
    }

    record Done(String what) {
    }

    private static final Topic<Answer> ANSWERS = Topic.of("cause.answers", Answer.class);
    private static final Topic<Done> DONE = Topic.of("cause.done", Done.class);

    private static final Cause.Source CLICKS = Cause.source("test clicks", Cause.Kind.INPUT);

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

    /** Two ledgers on two inboxes, and a part that hears what the second one's step sends. */
    private static final class Rig {
        final Atchung bus = Atchung.create();
        final HandClock clock = new HandClock(bus);
        final Tick tick = bus.tick(null).alarm(clock).whenOverdue(Tick.Overdue.FAIL);
        /** Each step's name and the cause it worked in, in order. */
        final List<String> seen = new ArrayList<>();
        final Ledger.Builder<Integer> a = Ledger.of(0);
        final Ledger.Builder<Integer> b = Ledger.of(0);
        final Step<Integer, Object> first = a.step("first", (s, o, out) -> {
            seen("first");
            out.result(o);
            return s;
        });
        final Step<Integer, Object> second = b.step("second", (s, o, out) -> {
            seen("second");
            out.send(DONE, new Done(String.valueOf(o)));
            return s + 1;
        });
        final Step<Integer, Object> last = a.step("last", (s, o, out) -> {
            seen("last");
            return s;
        });
        final Ledger<Integer> left;
        final Ledger<Integer> right;

        Rig() {
            left = a.build(tick.inbox("left"), "cause.left", 64);
            right = b.build(tick.inbox("right"), "cause.right", 64);
            tick.inbox("hearer").subscribe(DONE, d -> seen("heard " + d.what()), 64);
            right.state().onCommit(v -> seen("committed " + v.value()));
        }

        void seen(String what) {
            seen.add(what + " " + Cause.format(Cause.current()));
        }

        void settle() {
            tick.run(System.nanoTime() + 60_000_000_000L);
        }

        /** Start a run of {@code chain} as a click would: inside the click's cause. */
        long click(Chain<Integer, Object, ?> chain, Object args) {
            long click = CLICKS.next();
            Cause.within(click, () -> bus.publish(chain.topic(), chain.with(args)));
            settle();
            return click;
        }
    }

    /** The cause each entry of {@code seen} names, the text after its last space. */
    private static List<Long> causes(List<String> seen) {
        return seen.stream().map(s -> Cause.parse(s.substring(s.lastIndexOf(' ') + 1))).toList();
    }

    @Test
    void everyStepOfARunWorksInTheRunsOwnCauseAndSoDoesEverythingItMakesAnotherPartDo() {
        Rig r = new Rig();
        Chain<Integer, Object, Object> chain = Chain.start("save", r.left, r.first)
                .then(Object.class, r.right, r.second)
                .runsAreCauses()
                .build();

        long click = r.click(chain, "doc");

        List<Long> causes = causes(r.seen);
        assertEquals(4, causes.size(), r.seen.toString());
        long run = causes.get(0);
        assertEquals(Cause.Kind.RUN, Cause.kindOf(run), r.seen.toString());
        assertNotEquals(click, run, "the run is a cause of its own, not the click's");
        assertEquals(List.of(run, run, run, run), causes,
                "the second step on another ledger, the commit's listener and the part that heard the step's send all"
                        + " worked in the run: " + r.seen);
    }

    @Test
    void eachRunIsACauseOfItsOwnUnderOneSourcePerChain() {
        Rig r = new Rig();
        Chain<Integer, Object, Object> chain = Chain.start("save", r.left, r.first).runsAreCauses().build();

        r.click(chain, "one");
        r.click(chain, "two");

        List<Long> causes = causes(r.seen);
        assertNotEquals(causes.get(0), causes.get(1), "two runs, two causes: " + r.seen);
        assertEquals(Cause.sourceOf(causes.get(0)), Cause.sourceOf(causes.get(1)),
                "both from the chain's one source, so a reader groups runs by chain: " + r.seen);
    }

    @Test
    void aStepAfterAWaitWorksInTheRunNotInTheMessageThatEndedTheWait() {
        Rig r = new Rig();
        Chain<Integer, Object, Object> chain = Chain.start("ask", r.left, r.first)
                .any(Branch.of(ANSWERS)).within(Duration.ofSeconds(5))
                .then(Answer.class, r.left, r.last)
                .runsAreCauses()
                .build();

        r.click(chain, "q");
        long answer = CLICKS.next();
        Cause.within(answer, () -> r.bus.publish(ANSWERS, new Answer("yes")));
        r.settle();

        List<Long> causes = causes(r.seen);
        assertEquals(2, causes.size(), r.seen.toString());
        assertEquals(causes.get(0), causes.get(1), "the answer came in its own cause, and the run went on in its own");
    }

    @Test
    void aRunsChildRunWorksInTheParentsCause() {
        Rig r = new Rig();
        Chain<Integer, Object, Object> child = Chain.start("child", r.right, r.second).build();
        Chain<Integer, Object, Object> parent = Chain.start("parent", r.left, r.first)
                .any(child.asBranch()).within(Duration.ofSeconds(5))
                .then(Object.class, r.left, r.last)
                .runsAreCauses()
                .build();

        r.click(parent, "p");

        List<Long> causes = causes(r.seen);
        assertEquals(5, causes.size(), r.seen.toString());
        assertEquals(List.of(causes.get(0), causes.get(0), causes.get(0), causes.get(0), causes.get(0)), causes,
                "the child chain is not a cause itself, and its steps are the parent run's: " + r.seen);
    }

    @Test
    void withoutItAStepWorksInTheCauseThatDeliveredIt() {
        Rig r = new Rig();
        Chain<Integer, Object, Object> chain = Chain.start("save", r.left, r.first)
                .then(Object.class, r.right, r.second)
                .build();

        long click = r.click(chain, "doc");

        assertEquals(List.of(click, click, click, click), causes(r.seen), r.seen.toString());
    }
}
