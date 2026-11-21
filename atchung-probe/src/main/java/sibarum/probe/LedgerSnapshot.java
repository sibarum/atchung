package sibarum.probe;

import java.util.List;

/**
 * The open/close ledger as of one moment, for a reader outside the probe: the rollup's resource table, read while
 * the process runs rather than written at its end ({@link Probe#ledger(int)}; vexelray-gui's flight recorder,
 * {@code ledger}). The ledger records no sizes, so a snapshot has none.
 *
 * @param kinds  every kind ever registered, by name, with what it opened and closed
 * @param live   resources open now, of every kind
 * @param oldest the longest-open of them, oldest first, at most as many as asked for
 */
public record LedgerSnapshot(List<Kind> kinds, int live, List<Open> oldest) {

    public LedgerSnapshot {
        kinds = List.copyOf(kinds);
        oldest = List.copyOf(oldest);
    }

    /** One kind: how many were opened and closed since the probe started. Live is the difference. */
    public record Kind(String kind, long opened, long closed) {

        public long live() {
            return opened - closed;
        }
    }

    /**
     * One resource still open.
     *
     * @param kind        what it is
     * @param lane        the lane it was registered on, by key
     * @param seq         its registration number: lower is older
     * @param openedNanos when it was opened, on the probe's clock (nanoseconds since the probe started)
     * @param thread      the thread that opened it
     */
    public record Open(String kind, String lane, long seq, long openedNanos, String thread) {
    }
}
