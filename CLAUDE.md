# seamster — design notes

> Load when: editing anything in this package.

## Documentation conventions

Four places carry prose, and each has exactly one reader. Know which before writing a line.

**Written for the agent USING the module:**

- **`README.md`** — orientation: what the seams are, what each one is for, and the shapes a caller writes. The
  only doc read before any source is opened.
- **Godoc** — the package comment and every exported symbol (type, method, constant, variable): what it does,
  what to pass, what comes back, what the caller must hold up. The how-to-USE-it altitude, never the
  how-it-works one.

**Written for the agent DEVELOPING the module:**

- **`CLAUDE.md`** (this file) — the design rationale: why a mechanism is shaped this way, which alternatives were
  weighed and lost, which invariants are load-bearing, which test pins each one. **Most developer prose belongs
  here.**
- **Private comments** — unexported identifiers, and comments inside function bodies. They live in the code
  **because they are location-sensitive**: they say something a maintainer needs *at that line* and nowhere else.

Rules that follow from the split:

- **Godoc carries no rationale**, no rejected alternatives, and no examples borrowed from a consuming project — a
  user cannot see any of that and should not have to read past it. The *instruction* is godoc's ("wrap this call
  in an `Enabled()` check"); the *argument* for why the API forces it is this file's.
- **Developer prose never restates the code.** If a sentence is recoverable by reading the three lines beneath
  it, delete it.
- **Describe what IS, never what changed.** No "X was built and removed", "this replaced Y", "there is no longer
  a Z" — git holds that, and prose retelling it ages into a lie at the next edit while costing the reader the
  current picture. A rejected alternative earns a place only when it is a trap someone would otherwise walk
  into, and then it is written as a **standing constraint with its evidence** — "Do not soften this into a
  general `fmt` fallback: `%v` renders `Point{1,2}` and `Size{1,2}` as the same string" — not as a chronology.
  The test is whether a reader who never saw the other version could *act* on the sentence.
- **Embedded prose must be location-sensitive.** A comment that would read just as well here belongs here —
  proximity to the code is the only thing it has that this file does not, so it had better be using it. The
  clearest failure is a **free-floating block comment at the top of a file**: Go attaches it to no declaration,
  so no user ever sees it in godoc, and it names no line, so it is not location-sensitive either. Its
  user-facing half belongs in godoc or `README.md`; its rationale half belongs here.
- **One home per fact, per audience.** `README.md` orients and godoc specifies, so the two overlap by design.
  Within the developer half there is no such licence: a trap may be named twice — briefly at the line where
  someone would walk into it, in full here — and nothing else may be. Two copies of an argument means one of
  them is already going stale.

## Commit messages

Do not add a `Co-Authored-By:` trailer, or any other attribution line, to a commit message.

## The package owns mechanism, never assertion

seamster imports only the standard library, and that is load-bearing rather than incidental: a host embeds a
`Seamster` unconditionally, on production hot paths, so the package must never drag in `testing`. The direct
consequence is that **no method can fail a test** — a bounded wait reports `bool` and the caller asserts. Do not
"improve" this by taking a `*testing.T` or a `TestingT` interface.

`Variable` is the entry point most likely to erode this, because it is the only one that carries data out of the
host. The line it must not cross: record a value the host **already computes** for its own reasons, never one
derived for the seam's benefit. A value computed solely so a test can assert on it has moved the assertion into
production source, which is the thing the whole package is arranged to prevent.

## Why a rendezvous both returns a channel and blocks

A rendezvous is two steps — *arm*, then *receive* — and fusing them is a correctness problem, not a style one. A
wait that arms and blocks in one call can only arm **after** the operation it wants to observe has started, so any
arrival in that gap is lost forever. Hence `Waiter` returns the channel: the caller arms before the trigger and
receives after, leaving no gap.

Neither way of papering over a fused wait works. A goroutine calling a blocking wait merely **moves** the race
(it may not have registered before the host arrives) and leaks on timeout. A breakpoint closes the race honestly
but **freezes the host**, perturbing the timing under test and obliging a `Resume`. Because `Waiter` is race-free
on its own, `Break` is only for genuinely *holding* the host while a racing operation runs — a `Break` armed
purely to make an observation reliable is doing nothing a `Waiter` would not, and is worth deleting.

`Wait` and `WaitTimeout` still exist because the fused shape is correct and simpler whenever the host is
*already* running into the checkpoint (frozen at a breakpoint, or driven from another goroutine). They take
`ctx` — matching `Checkpoint`, so an abort is spelled one way throughout.

## `Wait` prefers the arrival over ctx, deliberately

`Wait` does a non-blocking check of the arrival channel before its two-case select. A lone two-case select picks
**at random** when both are ready, so a checkpoint the host genuinely reached would report as a miss whenever ctx
expires in the same instant — an intermittent false failure, in a package whose whole purpose is removing those.
`TestSeamster_WaitAbortsOnContext` covers it; deleting the pre-check makes that test fail, so it is not decoration.

## A name is a plain string

Every seam keys on the `string` it is given, and nothing stands between the two. A flexible `name any` — resolved
through a chain of `string` / `func() string` / `fmt.Stringer` / `encoding.TextMarshaler` — buys nothing worth its
price here, so do not reintroduce one. It costs a boxing allocation the `string` parameter does not, it admits
values that cannot become a stable name (`%v` renders `Point{1,2}` and `Size{1,2}` as the same `{1 2}`; a pointer
in a struct field renders as a per-run address), and defending against those means a runtime panic where a
`string` parameter gets a compile error instead.

The drift it was meant to prevent — a consult and its arming disagreeing on how a composite name is spelled — is
prevented by a function the host writes once and calls at both ends:

```go
func taskFault(task string) string { return "task:" + task }
```

**The name comes first in every signature**, after `ctx` where there is one, and any modifier follows it:
`InjectN(name, n)`, `WaitTimeout(ctx, name, timeout)`, `Variable(name, value)`. A new method putting its
modifier first would be the only one, for no reason a caller could infer.

Distinct names are **different keys**, with no cascade between a broad name and an entity-specific one: firing
`"stopped:flow-1"` does not wake a waiter on `"stopped"`, and each counts its own `Visits`. A host wanting both
granularities fires both. Do not add a cascade: it makes `Visits` ambiguous (does the broad count include the
specific arrivals?) and would need defining separately for every seam.

## What a name costs, measured

Assembling a name happens at the **call site, before the gate**, so it is the host's cost whether or not the
seams are live. Measured with `testing.AllocsPerRun` against a **disabled** Seamster, `task` a non-constant
string:

| Call site | allocs/op |
|---|---|
| `Checkpoint(ctx, "XY")` — constant | **0** |
| `if Enabled() { ... }` — any name | **0** |
| `Checkpoint(ctx, "a:"+task)` | 1 |
| `Checkpoint(ctx, taskFault(task))` — shared helper | 1 |
| `Variable("x", task)` — constant name, boxed value | 1 |
| `if Enabled() { Variable("x", task) }` | **0** |

A constant name is free, which covers most sites and needs no guard. Anything assembled costs the string it
builds — one allocation, whether spelled inline or through a helper, since the helper returns the same string
the concat would have. `Variable` always costs one even with a constant name, because its value is boxed, which
is why its godoc mandates the guard unconditionally.

The `Enabled()` guard is the only thing that reaches zero on a hot assembled site. Do not quietly drop it to
tidy a call up.

## A fault counts its trips, not its consults

`Trips` counts the consults that returned true, never every consult. Trips accrue only under names the test
armed, so the map is bounded by the test's own choices; consults accrue under every name the host builds, armed
or not — `taskFault(id)` across a soak test is a key per task. And "was this site reached at all" is already a
checkpoint's question; a consult count would answer it a second way.

The count lives in its own `trips` map, not beside the remaining count in `faults`. `faults` deletes a key on
exhaustion and on `Withdraw` so that presence means armed, and the trip count must survive both — monotonic for
the Seamster's lifetime, like `Visits`. `TestSeamster_TripsCountsFaultTrips` pins both survivals.

A trip fires no checkpoint. Wiring one in would make a `Waiter` on the fault's name work for free, at the price
the variable seam declines for the same reason: a trip would halt at a breakpoint armed on the same name and
land in its `Visits`. The same test pins that `Visits` stays zero. A test waiting on an asynchronous trip plants
a `Checkpoint` in the fault branch.

**Faults trip; checkpoints fire.** Keep the verbs apart in all prose, and do not describe a fault as firing.
"Fire" is the checkpoint's verb throughout — a checkpoint fires, a waiter is woken by the fire — so a fault
count spelled with it, `Fires` or `Fired`, reads as a checkpoint count. Do not rename `Trips` to `Faults`
either: a fault has two counts, the trips still armed and the trips that happened, and `Faults` names neither.

## A variable overwrites, and holds no history

`Variable` replaces the value under its key; there is no accumulating form, and adding one is the obvious wrong
turn. Overwrite bounds the cost by the number of **distinct keys**, which the test controls through the names it
chooses. Appending would bound it by the number of **calls**, which the test does not control at all — a
recording site sitting in a host's execution loop, exercised by a soak test, accumulates a slot per pass at a
single key. That asymmetry is the whole argument: the growth an author can reason about versus the growth they
cannot.

Nothing is lost that composition does not return. The value a history would be wanted for is an intermediate one
that a later pass overwrites, and the way to read it is to stop the host at the moment it holds: plant a
`Checkpoint` beside the recording site, `Break` there, `Capture` while the host is frozen, `Resume`.
`TestSeamster_VariableCapturedUnderABreakpoint` pins exactly that composition, so it is checkable rather than
merely asserted here.

## The variable seam owns no rendezvous

`Variable` deliberately does **not** fire a checkpoint, and `Capture` never blocks. Fusing them would look
economical — one namespace, `Visits` and `Waiter` working on variables for free — and it costs more than it
saves: a recording would halt at a breakpoint armed on the same name, `Visits` would count recordings alongside
genuine checkpoint arrivals, and `Variable` would need a `ctx` at every call site to honor a freeze it has no
business honoring.

The reason it can stay unfused is that a variable is **state, not an edge**. A checkpoint arrival is gone the
instant it happens, which is why that seam needs the arm-before-trigger discipline; a recorded value is still
sitting there when a late `Capture` runs. Most captures therefore need no ordering at all — the host has
finished the work under test by the time the test looks. The ones that do need ordering compose with the
checkpoint seam, which already solves it correctly.

## `Capture` returns `any`, not a generic

Do not replace this with a typed `Capture[T any](s *Seamster, ...) (T, bool)` — necessarily a package-level
function, since Go has no generic methods. It would be the only free function in a package where every entry
point is a method on `Seamster`, and it buys less than it appears to: with `(any, bool)`, a **bare** type assertion
(`v.(int)`) panics on a host-side type drift, and a panic in the test goroutine is a loud, correct failure. Only
`v, _ := x.(int)` is silent, and a discarded type assertion is visible in review. The godoc spells out the bare
form for this reason.

## Record a value, never a reference to live state

`mu` guards the map, not what a recorded pointer, slice, or map points at. The host goes on mutating that while
a test reads it from another goroutine — a data race the guard cannot see and the race detector will. Record a
scalar, or snapshot before recording. The package cannot enforce this; it is the recording site's to honor, as
is the `Enabled()` guard, which `Variable` needs at every site rather than only at computed-name ones because
its *value* parameter is boxed too.

## Breakpoints hold every arrival

An armed breakpoint freezes *every* goroutine reaching the checkpoint, not just the first, so a fan-out can be
gathered at one point and released by a single `Resume`. A rendezvous returns as soon as the first arrival lands.

What a rendezvous checks to see a hold already in place is `held`, the number of goroutines blocked **right
now**, raised before the block and lowered after it. Do not replace it with a channel closed on the first
arrival: a closed channel cannot reopen, so once a held goroutine leaves on its own ctx it goes on reporting a
hold, and a test runs its racing operation against a host that is not frozen.
`TestSeamster_BreakpointForgetsAnArrivalThatLeft` pins it.

`Break` on a name already armed is a **no-op**, and must stay one. Every held goroutine is blocked on the armed
entry's `release` channel and counted in its `held`, and `Resume` finds only the entry in the map — so
overwriting the entry leaves the earlier arrivals waiting on a channel nothing will ever close, until their own
ctx ends, and invisible to a rendezvous meanwhile. `TestSeamster_BreakRearmKeepsHeldArrivals` pins both halves.

## Ordering concurrent arrivals is composed, not built in

A test that must order arrivals at one site — branch L commits before R, with an operation landing while both
are held — gives each entity its own checkpoint name and breaks on each, then resumes one, waits for it to reach
a later checkpoint, and resumes the next. `TestSeamster_PerEntityBreakpointsOrderConcurrentArrivals` pins the
composition.

Do not add a gate — a hold that queues arrivals tagged with an identity key beside the name, and releases them
selectively — on the strength of ordering. Per-entity breakpoints order every arrival a test can name. What a
gate adds is control over arrivals it cannot name, such as a fan-out over generated IDs, and there it can only
pick by arrival order: enough to serialize a race whose outcome the test does not care about, never enough to
make a chosen arrival go first. Build it when a test needs that, not before.
