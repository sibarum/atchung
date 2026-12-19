package sibarum.atchung;

/**
 * A run of a {@link Chain} ended at a step that gave no outcome and held nothing: the end of a branch that should end.
 *
 * <p>A root run ends there and nobody needs to hear it. A child run, a chain used as a {@link Branch} of a wait, has a
 * wait that started it and waits for it to end, so it arrives there with a {@code Stopped}: an
 * {@link Chain.Builder#any ANY} goes on with it, which the next link may take by type or leave, ending the parent too;
 * an {@link Chain.Builder#all ALL} counts it as a branch that did not come back as waited for, so it goes on with a
 * {@link Missing}. Before this a stopped child never arrived, and a wait over nothing but chains, which no default
 * bounds, waited for it forever.
 *
 * @param chain the chain whose run stopped
 * @param at    the link whose step gave no outcome
 */
public record Stopped(String chain, String at) {
}
