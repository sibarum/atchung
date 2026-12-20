package sibarum.atchung;

import java.time.Duration;
import java.util.Objects;
import java.util.function.BiPredicate;
import java.util.function.Function;

/**
 * What a wait in a {@link Chain} waits for: a message on a topic, or a whole chain. A branch that is a chain makes
 * flows compose: an {@link Chain.Builder#all ALL} over two is two flows that join, an {@link Chain.Builder#any ANY}
 * over two is a race between flows, and one chain as a branch with a bound is a deadline on the whole of it
 * (vexelray-framework's {@code docs/plans/chains.md}, ruling 2).
 *
 * @param <X> what the branch arrives with: the message, or what the chain ends with
 */
public abstract class Branch<X> {

    private Branch() {
    }

    /** A message on {@code topic}: one that belongs to the waiting run, or to none (ruling 9). */
    public static <X> Branch<X> of(Topic<X> topic) {
        return new Message<>(Objects.requireNonNull(topic, "topic"), null, null);
    }

    /**
     * A message on {@code topic} that {@code takes} accepts, given the outcome its wait was entered with. A message it
     * refuses is not this branch's, as one on another topic is not: the wait goes on waiting, and a NONE is not broken
     * by it. That is how one press among every press is waited for (a dialog's OK, by its address), and how a message is
     * matched to a run by something the run was started with rather than by a key the application writes into its
     * messages (ruling 9). {@code takes} runs on the waiting chain's owner, in the delivery, so it touches nothing.
     */
    @SuppressWarnings("unchecked")
    public static <X> Branch<X> of(Topic<X> topic, BiPredicate<Object, ? super X> takes) {
        Objects.requireNonNull(takes, "takes");
        return new Message<>(Objects.requireNonNull(topic, "topic"), (BiPredicate<Object, Object>) takes, null);
    }

    /**
     * A message on {@code topic} that {@code takes} accepts, as {@link #of(Topic, BiPredicate)}, arriving as what
     * {@code as} makes of it: a record's constructor reference, which captures nothing, as ALL's {@code as} is. That is
     * how two branches of one type are told apart by the links after them: a dialog's OK arrives as {@code Confirmed}
     * and its Cancel as {@code Declined}, though both are presses, and the next link picks by type as always.
     */
    @SuppressWarnings("unchecked")
    public static <X, Y> Branch<Y> of(Topic<X> topic, BiPredicate<Object, ? super X> takes,
                                      Function<? super X, ? extends Y> as) {
        Objects.requireNonNull(takes, "takes");
        Objects.requireNonNull(as, "as");
        return new Message<>(Objects.requireNonNull(topic, "topic"), (BiPredicate<Object, Object>) takes,
                (Function<Object, Object>) as);
    }

    /**
     * A message on {@code topic} that {@code takes} accepts, given what the waiting <b>run started with</b> rather than
     * what its wait was entered with: the args of its chain's {@link Chain#with}, or of the root run a child run belongs
     * to. That is how a run hears only what continues it: a drag's moves at the address of the press that began it,
     * however many links lie between (vexelray-framework's {@code docs/plans/flows-first.md}, P3). Otherwise as
     * {@link #of(Topic, BiPredicate)}.
     */
    @SuppressWarnings("unchecked")
    public static <X> Branch<X> ofRun(Topic<X> topic, BiPredicate<Object, ? super X> takes) {
        Objects.requireNonNull(takes, "takes");
        return new Message<>(Objects.requireNonNull(topic, "topic"), (BiPredicate<Object, Object>) takes, null, true);
    }

    /** As {@link #ofRun(Topic, BiPredicate)}, arriving as what {@code as} makes of it, as {@link #of(Topic,
     * BiPredicate, Function)} does. */
    @SuppressWarnings("unchecked")
    public static <X, Y> Branch<Y> ofRun(Topic<X> topic, BiPredicate<Object, ? super X> takes,
                                         Function<? super X, ? extends Y> as) {
        Objects.requireNonNull(takes, "takes");
        Objects.requireNonNull(as, "as");
        return new Message<>(Objects.requireNonNull(topic, "topic"), (BiPredicate<Object, Object>) takes,
                (Function<Object, Object>) as, true);
    }

    /** The topic a message branch hears; null for a chain. */
    public Topic<?> topic() {
        return this instanceof Message<?> m ? m.topic : null;
    }

    /** What the branch is called in a {@link Missing} or a trace. */
    abstract String label();

    /** Whether {@code value} is what this branch waits for, as an {@link Chain.Builder#all ALL} counts it. */
    abstract boolean takes(Object value);

    /** A message branch. */
    static final class Message<X> extends Branch<X> {
        final Topic<?> topic;
        /** What a message must pass, given what its wait was entered with; {@code null} takes every one. */
        final BiPredicate<Object, Object> where;
        /** What a message arrives as; {@code null} arrives as itself. */
        final Function<Object, Object> as;

        /** Whether {@link #where} is given what the run started with ({@link #ofRun}), not what the wait was entered with. */
        final boolean byRun;

        Message(Topic<?> topic, BiPredicate<Object, Object> where, Function<Object, Object> as) {
            this(topic, where, as, false);
        }

        Message(Topic<?> topic, BiPredicate<Object, Object> where, Function<Object, Object> as, boolean byRun) {
            this.topic = topic;
            this.where = where;
            this.as = as;
            this.byRun = byRun;
        }

        /** Whether {@code event} is this branch's, in a wait entered with {@code entered}. */
        boolean hears(Object entered, Object event) {
            return where == null || where.test(entered, event);
        }

        /** What {@code event}, which this branch {@link #hears}, arrives at its wait as. */
        Object arrival(Object event) {
            return as == null ? event : as.apply(event);
        }

        @Override
        String label() {
            return topic.name();
        }

        @Override
        boolean takes(Object value) {
            // A message arrives only from its own topic, so what is checked here is what it arrived as.
            return as != null || topic.payloadType().isInstance(value);
        }
    }

    /**
     * A chain used as a branch, from {@link Chain#asBranch()}. It starts with the outcome the wait was entered with,
     * runs as a child of the waiting run, and arrives with what it ends with: its last outcome, or a {@link Stopped}
     * when it ended at a step that gave none. Its own bound is a deadline on the whole
     * of it; without one, each of its waits keeps its own, so it ends (ruling 4).
     */
    public static final class OfChain<X> extends Branch<X> {
        final Chain<?, ?, X> chain;
        final Bound bound;

        OfChain(Chain<?, ?, X> chain, Bound bound) {
            this.chain = chain;
            this.bound = bound;
        }

        /** A deadline on the whole chain: when it runs out the chain is cut and the branch arrives with a {@link TimedOut}. */
        public OfChain<X> within(Duration deadline) {
            return new OfChain<>(chain, Bound.of(deadline));
        }

        /** No deadline on the whole chain, which is also what it has unless {@link #within} says otherwise. */
        public OfChain<X> forever() {
            return new OfChain<>(chain, null);
        }

        @Override
        String label() {
            return chain.name();
        }

        @Override
        boolean takes(Object value) {
            return chain.ends().isInstance(value);
        }
    }
}
