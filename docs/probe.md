# The probe: verbose on demand

`atchung-probe` is the profiling seam the whole stack reports through. It is off unless asked, it costs
essentially nothing when off, and when it is on it answers three questions in one block of text:

- **how long** — spans, with percentiles and a self time
- **how many** — counters, with a peak
- **what is still open** — a resource ledger, which is the leak half

It lives in the Atchung repo because Atchung is the only artifact the whole graph already roots on, and it is
a **separate module with no dependencies of its own** so that a layer can take the probe without taking the
event bus. That is what lets `vexelray-vulkan`, `vastir` and `supir` carry instrumentation at all.

## Turning it on

The switch is one setting, available as a system property or — identically, on every operating system — an
environment variable. The property wins if both are set.

```bash
-Dprobe=all                  # every lane
-Dprobe=frame,gpu            # two lanes
PROBE=all                    # the same thing, and the form a native binary understands
```

| property | env | what it does |
|---|---|---|
| `probe` | `PROBE` | `off` (default), `all`, or a comma-separated list of lanes |
| `probe.out` | `PROBE_OUT` | write to this file instead of stdout |
| `probe.trace` | `PROBE_TRACE` | one line per event as it happens, not just the rollup |
| `probe.every` | `PROBE_EVERY` | also print a rollup every N milliseconds |
| `probe.slow` | `PROBE_SLOW` | print any span over N milliseconds the moment it closes |
| `probe.format` | `PROBE_FORMAT` | `text` (default) or `csv` — the correlation log, [below](#reading-a-run-back-the-correlation-csv). Implies `probe.trace` |
| `probe.stacks` | `PROBE_STACKS` | record allocation stacks in the resource ledger |
| `probe.top` | `PROBE_TOP` | rows per lane in the rollup (default 12) |
| `probe.passes` | `PROBE_PASSES` | time each GPU pass and draw on the device, as late spans on the `gpu` lane. Off even with every lane on; `Probe.timePasses(boolean)` turns it on and off while the process runs (ottermate's `gpu on` / `gpu off`) |

A rollup is always printed at exit, through a shutdown hook. `probe.every` exists because a shutdown hook
does not run on a hard kill, and the run worth profiling is often the one that ends that way.

### From the calculator demo

```bash
mvn compile exec:exec -Pprofiler
mvn compile exec:exec -Pprofiler "-Dprobe=gpu,frame" "-Dprobe.out=run.log"
```

The `profiler` profile sets `probe=all`, a rollup every 2 s, a 16 ms slow threshold and ledger stacks.
Anything on the command line overrides it.

## The lanes

| lane | what reports there |
|---|---|
| `bus` | Atchung publish, fan-out, mailbox depth, drops, pump drains |
| `state` | `State<T>` commits and CAS retries |
| `time` | the Kronometer kernel: ticks, batches, handoffs, overrun, and the baton's `gate.open` / `gate.woke` |
| `anim` | effects and graph invalidation |
| `input` | Tactroller's OS snapshot, the publish, drag recognition |
| `frame` | the GUI frame loop, and the wait between frames |
| `layout` | dispatch, drain, flex layout, geometry resolution |
| `draw` | canvas emission, vertex and run counts |
| `gpu` | fence wait, acquire, submit, present, swapchain rebuilds, native resource lifetimes, and the marks `frame.image`, `frame.latency`, `dwm.start` / `dwm.presented` |
| `shader` | Supir parsing, SPIR-V lowering, shader-cache hits and misses |
| `app` | yours; nothing in the framework publishes here |

### Marks the stack publishes for reading a stall

Marks are instants, not spans, and **exist only in the trace** (`-Dprobe.format=csv`, which an automation run turns on):
the rollup counts them and nothing more. All of them are guarded by `Probe.ON`, so a normal build pays nothing.

| lane | kind | `detail` | answers |
|---|---|---|---|
| `frame` | `frame.present`, `loop.park` | frame number; the park's budget | was a gap covered by a park (see *The gap hunt*) |
| `frame` | `wake`, `wake.post` | which tree; what was nudged | what ended a park, and from which thread |
| `time` | `gate.open` | `-> <thread>` | the sender of a baton pass between the kernel and a shred |
| `time` | `gate.woke` | empty | the receiver's first instruction after it. **The gap between the two is the scheduler's** (a virtual thread waiting for a carrier, a carrier waiting for the OS), which no span on either side can see. On the machine measured it is 50 to 100 us |
| `gpu` | `frame.image` | `frame=N image=I acquire=R` | which swapchain image a frame got. The same index on consecutive frames was seen in steady state on Windows, where the compositor releases the image at once |
| `gpu` | `frame.latency` | `frame=N slot=S submit-to-fence Tus` | submit to the fence's wait returning, from the CPU's side. Climbing over a burst and then plateauing at a multiple of the refresh interval is a **full present queue**, not a slow GPU |
| `gpu` | `dwm.start`, `dwm.presented` | `vblank=… phaseUs=… composed=… submitted=… confirmed=… late=… outstanding=…` | where in the refresh interval a frame began and was presented. **Read `phaseUs`**, which counts 0 to the interval (6944 at 144 Hz): five frames whose phases ascend within one interval were produced faster than they can be shown. The counts only follow this application's own presents. Windows only |

### Reading a stall: the method that found the burst

A late frame is a symptom, and the order that works is: find it, find what the loop was doing, then ask of each
candidate cause whether the rows say it was *busy* or *waiting*.

1. **Find the gap.** `loop.park` rows say whether a gap was allowed; a `frame.present` after a gap the park does not
   cover is the stall.
2. **Read the rows inside it, in time order.** Frame-loop rows (`frame`, `time`, `gpu`) with the thread name beside them
   say which thread was doing what. A `wait fence` of 20 ms with a `queue submit` of 50 us before it is the CPU waiting,
   not working.
3. **Separate the GPU from the queue in front of it.** `frame.latency` small for most frames and then one large is a
   queue draining. Large for every frame is a slow GPU.
4. **Put the frames on the display's clock.** `dwm.*` `phaseUs` on consecutive frames. A burst is frames whose phases
   rise inside one interval; the wait that follows is the display catching up at one frame per refresh.
5. **Prove it by removing it.** Change one thing (`-Dvexelray.present.flush=true`, a frame ceiling, a swapchain image
   count) and look at the same rows. A cause that is only inferred from timings is one experiment short.

The worked case, with the numbers, is `vexelray-framework/docs/architecture.md`, *what the stall probes found*.

## Reading a report

```
lane   span                                count      total      mean       p50       p99       max       self
frame  wait for events                        28      4.20s  149.93ms  167.77ms  167.77ms  200.67ms      4.20s
frame  frame                                  29    63.18ms    2.18ms    1.05ms   20.97ms   24.47ms     3.61ms
gpu    present frame                          29    59.57ms    2.05ms    1.05ms   20.97ms   22.79ms    12.85ms
gpu    wait fence                             29     2.58ms    89.0us    57.3us   655.4us   667.0us     2.58ms
```

Spans **nest**, and `self` is the column that localises a cost: `frame` totals 63 ms but only 3.6 ms of that is
the loop's own work — the rest is in `present frame`, whose own self time is 12.85 ms. Read down the self
column, not the total column, to find where time actually went.

**p99 and max, not mean.** A loop averaging 2 ms that spikes to 25 ms is a visibly broken loop with a healthy
average, and every stutter complaint has that shape. Durations go into a log-scale histogram (four buckets per
octave, ~12% resolution), so percentiles cost a fixed 2 KB per name and no allocation per sample.

Three rows are worth knowing by name:

- **`gpu wait fence`** — one frame is in flight, so this is the CPU waiting on the GPU to finish the previous
  frame. A large fence wait next to a small everything-else means the application is not the problem.
- **`frame wait for events`** — the loop parked on an empty queue. This is *supposed* to dominate: a
  render-on-demand application spends its life here. It is an **idle span** (`Probe.idleZone`), so it is
  measured but never trips `probe.slow`.
- **`<topic> depth`** in the counter table — a pumped mailbox's occupancy at publish time. Read the `max`
  column. A mailbox that averaged 2 and once reached its capacity is one publish away from dropping, or did.

### Mailbox rows

The rows above are per **topic**: two mailboxes on one topic count into the same `<topic> depth`,
`<topic> dropped` and `<topic> batch`, and `pump drain` / `pump delivered` are per pump. A mailbox subscribed with a
**name** — `Pump.subscribe(String mailbox, ...)`, one twin of each form, where a declared subscriber's name is its
`class#method` — writes three more rows on the `bus` lane beside them, and those rows do not change:

| kind | detail | when | thread |
| --- | --- | --- | --- |
| `enqueue` | `<mailbox> <depth>` | a message was queued; the depth after (a fold that supersedes a cell is an enqueue too) | the publisher's |
| `deliver` | `<mailbox> <count>` | the pump handed the subscriber a batch of this many | the one that drains |
| `drop` | `<mailbox> <policy>` | the mailbox refused or shed a message, one row per message; `<policy>` is the `Backpressure` name (`FAIL`, `DROP_NEWEST`, `DROP_OLDEST`, `COALESCE_LATEST`) | the publisher's |

```
seq,t_mono_ns,t_wall,thread,lane,kind,cause,detail
7,5102300,2026-10-19T03:12:39.101231Z,vexel-component-ui,bus,enqueue,3f2a1.i02.1c,dev.example.Worker#onJob 1
9,5310800,2026-10-19T03:12:39.101440Z,vexel-component-worker,bus,deliver,,dev.example.Worker#onJob 1
```

A named mailbox in an **ordered** pump (`Atchung.orderedPump()`) writes the same rows with the message's arrival
number, its stamp, at the end: `enqueue` is `<mailbox> <depth> <stamp>`, and `deliver` is one row per message,
`<mailbox> 1 <stamp>`, since an ordered drain interleaves its mailboxes rather than handing each a batch. The stamps
come from one counter per pump, so across all its mailboxes they say which message arrived first; a fold that
supersedes a cell writes the newer stamp. A plain pump's rows are as above.

An unnamed mailbox writes none of them. A `FAIL` mailbox writes its `drop` before the `Fatal` policy runs, so it is
the last row that mailbox writes. Each row costs what the `<topic> depth` row costs: the name is fixed at subscribe,
the detail is composed only when tracing (`Probe.mark(lane, kind, subject, n)`), and nothing is done when the probe
is off. In the rollup each kind is one counter whose count is the number of rows.

### Inbox rows

An `Inbox` writes two rows on the `bus` lane, each **in the message's own cause**, so a reader following one cause
sees every inbox it reached and everything a component sent on because of it:

| kind | detail | when | thread |
| --- | --- | --- | --- |
| `send` | `<topic> from <inbox> <hops>` | a component's step sent through its `Sender` | the inbox's lane |
| `receive` | `<topic> to <inbox> [<mailbox>] <hops>` | a tick delivered the message to a subscriber | the inbox's lane |

`<mailbox>` is there when the subscription was named, `Inbox.subscribe(String mailbox, ...)`, as a pump's is: the
framework names each `@Subscribe` mailbox by its `class#method`, so a delivery to the GUI's one inbox says which view
method it reached (`... to widgets dev.example.View#timeline 1`). Both details are fixed at subscribe.

These rows are a contract with the VexelRay Inspector, which draws the bus as a circuit from them
(`vexelray-inspector/docs/bus-circuit.md` §3): change their shape there first.

### Tick rows

A `Tick` that delivers anything writes, on the `bus` lane and the coordinator's thread, its `tick` zone, the counts
`tick rounds` and `tick delivered`, and then one row of its own:

| kind | detail | when |
| --- | --- | --- |
| `tick.ran` | `#<number> <rounds> rounds <delivered> delivered [carried]` | the tick ended; `carried` when its deadline cut it short with messages still queued |

The number counts from one per `Tick` (`Tick.number()`), and a run with nothing queued is not counted, so a reader
can name a tick and place the rows of its thread between its zone's start and this row in it. The detail is composed
only when tracing.

### The resource ledger

```
resource                                     opened     closed       LIVE
AtlasTexture                                      2          0          2
SampledColorTarget                               37         12         25
```

A leak in this stack is rarely a leak of Java objects — it is a swapchain that outlived its window, a render
target remade on every resize, a subscription nothing closed. All of those own a native handle behind a
`long`, so a heap dump cannot see them. The ledger registers on construction and strikes off in `close()`, and
**a kind whose LIVE count grows across two rollups of the same workload is the leak.** With `probe.stacks=true`
each outstanding entry carries the stack that allocated it.

The ledger holds a **strong** reference to everything registered. That is deliberate: a weak one would let the
object under investigation vanish before it could be named, and "something leaked but it has been collected"
is not a report.

## Reading a run back: the correlation CSV

A log a program reads is not a log a person watches, and the two want opposite things: columns that line up,
or fields that split. `probe.format=csv` emits the same events as one row per line.

```bash
-Dprobe=all -Dprobe.format=csv -Dprobe.out=run.csv
```

`csv` implies `probe.trace`, because a correlation log holding only the spans that happened to be slow is not
one. The file opens with its header and then holds rows and nothing else:

```
seq,t_mono_ns,t_wall,thread,lane,kind,cause,detail
1,4012200,2026-09-02T04:31:07.881972Z,main,app,cause.process,,3f2a1 pid=48213
2,4185700,2026-09-02T04:31:07.882145Z,main,bus,input depth,3f2a1.i02.1c,3
3,4213900,2026-09-02T04:31:07.882173Z,Loop,frame,frame.present,3f2a1.t04.29,#41
4,4219100,2026-09-02T04:31:07.882178Z,Loop,frame,loop.park,,16ms
```

The banner and every rollup go to **stderr** instead — including `Probe.dump()` — so the data file needs no
skip-the-prose rule from any consumer, and the header is the one line they can all be told about.

Four decisions in that row are worth knowing, because reading the file depends on them:

- **`t_mono_ns` is the sort key, never `seq`.** It is monotonic, so it cannot step sideways and sort two events
  into an order that never happened. `t_wall` is for people, and for joining this file against anything
  outside the process.
- **`seq` is there so that loss is *detectable*.** A gap that is a dropped line looks exactly like a gap that
  is a stall unless the numbering says which it was. It also breaks ties when two threads land in the same
  nanosecond. `seq` and `t_mono_ns` are both taken under the writer's lock, so the file's own line order, `seq`
  order and `t_mono_ns` order agree.
- **One event is one physical line, always.** RFC 4180 permits a raw newline inside a quoted field, and a
  single stack trace written that way ends the file's usefulness: `sort`, `grep -n` and `awk` stop describing
  events and start describing fragments of them. Newlines are flattened to spaces; commas and quotes are
  quoted the way a reader expects.
- **`detail` is last**, so a naive split on commas keeps working when it contains one. That is why `cause`,
  added 2026-10-24, sits before it: the cause the row was written in ([correlation.md](correlation.md)), empty
  when there was none. The first row after the header is `cause.process`, which names the process its causes
  began in, and a `cause.source` row resolves each source's key to its name. `CsvView` finds `detail` by the
  header, so a file from before causes reads as it always did.

The format is decided in the same static initialiser as the switch, so one process is one format for its whole
life. There is one writer and one file on purpose: parallel writers are what make correlation lie, because
separate buffers flush at different times and the order on disk stops being the order that happened.

### `csvview`

`CsvView` reads the file back. It lives beside the writer because a reader in another repository would drift
from the *format* the first time it changed — the same failure one step further out.

```bash
java -cp atchung-probe/target/classes sibarum.probe.CsvView run.csv --gaps
```

```
csvview <run.csv> [options]
  --gaps [ms]     stretches with no frame in them, judged against the preceding park
  --lane <names>  comma-separated lanes to keep
  --kind <text>   kinds containing this
  --thread <text> threads containing this
  --grep <text>   rows mentioning this anywhere
  --tail <n>      only the last n rows
```

`--gaps` defaults to 100 ms. The filters combine as "and" — an investigation narrows — and match
case-insensitively, since the producer chose the casing and the person at the terminal should not have to
guess it; `--lane` is the exception, an exact set, because a lane is a closed vocabulary and a partial match
there would silently widen the answer. Rows are returned in time order, and a torn last line is skipped
rather than fatal: a run that was killed mid-write is the normal case here.

Missing sequence numbers are reported on stderr first and unconditionally. Every other answer is computed
from the rows that are present, so a reader who is not told about the missing ones is being invited to
conclude something from a hole.

The gap rule is also there as values, for rows that never were a file: `CsvView.gapsOf(rows, thresholdNanos)`
returns one `Gap` per silence (the frame before it, the suspect inside it, the frame after, the park meant to cover
it, and a `Verdict`), over anything that implements `CsvView.Stamped`. `--gaps` is that list printed; the
automation socket's `gaps` verb (vexelray-gui, over the rows a live sink keeps) is the same list printed its own
way, so the two cannot disagree about what a stall is.

### The gap hunt

The highest-value question this format serves, and the one thing `awk` cannot answer on its own, because **a
gap is only a finding if the loop was supposed to be running.** Two marks carry that rule, and a loop has to
emit them under these exact names:

| kind | what it has to mean |
|---|---|
| `frame.present` | emitted every frame, so a stretch without one is a stretch with no frames |
| `loop.park` | the loop went to sleep, with `detail` saying how long it was *allowed* to sleep — a millisecond count (`16ms` or `16`), or `forever` |

Nothing in this repository publishes them; a frame loop does, with `Probe.mark(Lane.FRAME, "frame.present",
...)`. The park is what makes a verdict possible: a render-on-demand loop parks indefinitely when nobody is
looking, so without it a thirty-second doze and a thirty-second hang are the same silence. A gap covered by
the park that precedes it is expected, and a gap that is not is a stall — and the row before it is the
suspect, which is the whole reason the log is one file in time order rather than several.

"Covered" is judged against the same threshold the hunt uses. Frame to frame is the park *and* the next frame's
own work, so a loop idling on a 200 ms floor shows gaps of 200.7 ms; the 0.7 ms the park leaves uncovered is a
frame being drawn, not a silence. A gap is a stall when nothing said the loop would sleep, or when the part the
park does not cover is itself at least the threshold. (The first version compared the budget with the whole gap
and called every idle frame on the gui demo a stall.)

```
1 gap of 100ms or more:

  2026-09-02T04:31:11.113806Z for 2103.4ms  [STALL - parked on 16ms, which does not cover it]
    from  41,7103400000,2026-09-02T04:31:11.113806Z,Loop,frame,frame.present,#41
    last  42,7180200000,2026-09-02T04:31:11.190604Z,worker,app,save,writing 40MB
    to    43,9206800000,2026-09-02T04:31:13.217206Z,Loop,frame,frame.present,#42
```

`read`, `filter`, `gaps` and `loss` are public, because reading a run back is not only this command's job: a
test that asserts what its own run recorded is doing the same thing, and would otherwise reimplement it
slightly differently.

## Reading a run as it happens: live sinks

The file is for afterwards. Code in the same process that wants the rows *now* — the flight recorder behind the
automation socket, a test asserting what it just caused — attaches a `LiveSink`:

```java
LiveSink sink = (seq, tMonoNs, tWallNs, thread, lane, kind, detail) -> {
    int i = (int) (seq & MASK);              // copy into arrays allocated once; nothing else
    seqs[i] = seq; monos[i] = tMonoNs; kinds[i] = kind; details[i] = detail;
};
boolean feeding = Probe.attach(sink);        // false when the probe is off: harmless, and nothing arrives
...
Probe.detach(sink);
long lost = Probe.liveSinkFailures();        // rows a sink threw on, summed over every sink
```

What a sink is promised:

- **Exactly the file's rows, in the file's order, under the file's `seq`.** Every row the output gets — traced
  events, and the `SLOW` spans of an untraced run — goes to every attached sink as well, in either format. In
  the text format the file prints no `seq`, but the rows are numbered all the same. The banner, the header and
  the rollups are not rows and are not delivered.
- **`seq` is gapless across the process**, so a gap a sink sees is a row it was not given: it attached late,
  or it threw. The first row it gets is the first one written after `attach` returns; none arrive after
  `detach` returns. Attaching the same sink twice attaches it once.
- **The fields, as arguments, not a row object** — so the hand-off allocates nothing and there is nothing to
  hold onto by mistake. They are the CSV columns' *values*: `t_wall` as epoch nanoseconds rather than formatted,
  the `Lane` itself rather than its key, and `detail` exactly as the call site passed it (`""` for none),
  unquoted and with its line breaks — quoting and flattening are the file's concern. The strings are the ones
  the probe already built for the line, so keeping a reference is free.
- **Several sinks**, called in the order they were attached. The set is copied on write and only ever read
  under the output's lock, so attaching is not on the hot path and delivering takes no lock of its own.

What it asks in return: `row` runs on the emitting thread, **inside the one lock that serialises the output** —
that is what makes its order the file's order — so every other thread that emits is waiting on it. Copy and
return. Do not block, do not log, do not call back into `Probe` (a row a sink emits from inside `row` still
reaches the file, but no sink is handed it).

A sink that throws costs that row and nothing else. The row is dropped for that sink only — the others still
get it — the failure is counted in `Probe.liveSinkFailures()` and in the rollup, the first failure of each sink
is printed once on stderr with its stack, and the sink stays attached. It sees what it lost the way any reader
does: as a gap in `seq`. Nothing a sink does reaches the call site.

`Probe.ON` still decides once, at class load; a live sink does not turn the probe on. Registration is plain
code — no `ServiceLoader`, no reflection — so it is native-image clean like the rest of the module.

## Instrumenting new code

```java
if (Probe.ON) Probe.count(Lane.BUS, someName);          // the guard comes first, always

try (Zone z = Probe.zone(Lane.APP, "recompute")) { ... } // spans need no guard unless the name is built

Probe.opened(Lane.GPU, "MyTarget", this);                // in the constructor
Probe.closed(Lane.GPU, "MyTarget", this);                // in close()

Probe.span(Lane.GPU, "pass p2g", began, nanos, "queue=compute submit=12"); // timed elsewhere, told late
```

`Probe.span` is for a span whose time is known only after it ran, as GPU work's is once its fence is seen. It is
counted in the rollup like a zone, and its row reads `<duration> at=<start> [detail]`, the start on the same clock as
the CSV's `t_mono_ns`, so a reader can put it where it happened. The row is written when it is told, in order with
the rest.

Three rules, and they are the whole discipline:

1. **`Probe.ON` is a `static final boolean` assigned in a static initialiser.** Not a compile-time constant, so
   downstream modules do not bake it in and the switch stays a runtime switch — but the JIT sees a field that
   can never change and folds `if (Probe.ON)` out of every method it compiles.
2. **Guard before you build an argument.** `Probe.count(lane, topic.name() + " depth")` computes the string
   whether or not anything is profiling. Cache such a label in a field at construction time, guarded by
   `Probe.ON` (see `PumpedReg`), or use a name the caller already holds.
3. **Nothing throws.** A probe that fails must lose a line, never take the process with it.

## What it costs

Off: a predictable branch on a folded constant, which is to say nothing measurable.

On: one `System.nanoTime()` pair per span, a `ConcurrentHashMap` lookup on a bare name (the maps are per lane,
so no key has to be composed), and lock-free adders. Zones are **pooled per thread and per nesting depth** and
never allocated — a profiler that allocates on the path it is measuring changes the allocation rate it was
installed to explain. Output is serialised on the sink, which is a lock taken once per traced line and once per
report, never per span. Live sinks are fed inside that same lock and add no lock and no allocation of their own;
the only extra work per row is the calls themselves, plus reading the wall clock in the text format (the CSV
reads it anyway). With no sink attached, the cost is one array-length check.
