/*
Copyright (c) 2026 Microbus LLC and various contributors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package seamster

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"
)

// A composite name built by a shared function, called at both the consult and the arming so the two cannot
// drift apart - the shape a host is expected to use for a name that identifies one entity.
func taskFault(task string) string { return "task:" + task }

func stopName(flow string) string { return "stopped:" + flow }

func commitName(branch string) string    { return "beforeCommit:" + branch }
func committedName(branch string) string { return "committed:" + branch }

func TestSeamster_DisabledIsInert(t *testing.T) {
	s := New(false)
	// Arming has no effect because consults short-circuit on the disabled gate.
	s.Inject("boom")
	s.InjectN("boom", 5)
	if s.IsFault("boom") {
		t.Fatal("disabled Seamster tripped a fault")
	}
	if s.Enabled() {
		t.Fatal("Enabled reported true for a disabled Seamster")
	}
	// Checkpoint on a disabled Seamster must not block even with a breakpoint armed.
	s.Break("cp")
	done := make(chan struct{})
	go func() {
		s.Checkpoint(context.Background(), "cp")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Checkpoint blocked on a disabled Seamster")
	}
}

func TestSeamster_FaultTripsOnce(t *testing.T) {
	s := New(true)
	s.Inject("boom")
	if !s.IsFault("boom") {
		t.Fatal("armed fault did not trip")
	}
	if s.IsFault("boom") {
		t.Fatal("one-shot fault tripped twice")
	}
}

func TestSeamster_FaultCountAndClear(t *testing.T) {
	s := New(true)
	s.InjectN("boom", 3)
	trips := 0
	for s.IsFault("boom") {
		trips++
		if trips > 10 {
			t.Fatal("fault never stopped tripping")
		}
	}
	if trips != 3 {
		t.Fatalf("expected 3 trips, got %d", trips)
	}

	s.InjectN("boom", 5)
	s.Withdraw("boom")
	if s.IsFault("boom") {
		t.Fatal("cleared fault still tripped")
	}
}

func TestSeamster_TripsCountsFaultTrips(t *testing.T) {
	s := New(true)

	// Neither consulting an unarmed fault nor arming one is a trip.
	if s.IsFault("boom") {
		t.Fatal("unarmed fault tripped")
	}
	s.InjectN("boom", 3)
	if got := s.Trips("boom"); got != 0 {
		t.Fatalf("expected 0 trips before any consult of the armed fault, got %d", got)
	}

	for i := 1; i <= 3; i++ {
		if !s.IsFault("boom") {
			t.Fatalf("armed fault did not trip on consult %d", i)
		}
		if got := s.Trips("boom"); got != i {
			t.Fatalf("after %d trips expected %d, got %d", i, i, got)
		}
	}

	// Running out of trips does not reset the count, and the consult that finds the fault exhausted adds nothing.
	if s.IsFault("boom") {
		t.Fatal("exhausted fault still tripped")
	}
	if got := s.Trips("boom"); got != 3 {
		t.Fatalf("exhaustion should leave the count at 3, got %d", got)
	}

	// Nor does Withdraw.
	s.InjectN("boom", 5)
	s.IsFault("boom")
	s.Withdraw("boom")
	if got := s.Trips("boom"); got != 4 {
		t.Fatalf("Withdraw should leave the count at 4, got %d", got)
	}

	// Distinct names count independently, and a trip fires no checkpoint under the same name.
	if got := s.Trips("other"); got != 0 {
		t.Fatalf("unrelated fault should have 0 trips, got %d", got)
	}
	if got := s.Visits("boom"); got != 0 {
		t.Fatalf("a trip should not count as a checkpoint visit, got %d", got)
	}

	// Disabled Seamster counts nothing.
	d := New(false)
	d.Inject("boom")
	d.IsFault("boom")
	if got := d.Trips("boom"); got != 0 {
		t.Fatalf("disabled Seamster should report 0 trips, got %d", got)
	}
}

func TestSeamster_NamesTargetingDifferentEntitiesAreIndependent(t *testing.T) {
	s := New(true)
	s.Inject(taskFault("Charge"))
	if s.IsFault(taskFault("Refund")) {
		t.Fatal("a fault named for Charge tripped for Refund")
	}
	if !s.IsFault(taskFault("Charge")) {
		t.Fatal("a fault named for Charge did not trip for Charge")
	}
	// The helper only builds a string, so a site spelling that string literally finds the same fault.
	s.Inject(taskFault("Charge"))
	if !s.IsFault("task:Charge") {
		t.Fatal("the literal form of the same name did not find the fault")
	}
}

func TestSeamster_WaiterRendezvous(t *testing.T) {
	s := New(true)
	// Arm first, then let the host pass the checkpoint - no goroutine and no sleep-to-register, because Waiter
	// registers the waiter before it returns.
	reached := s.Waiter("cp")
	s.Checkpoint(context.Background(), "cp")
	select {
	case <-reached:
	case <-time.After(time.Second):
		t.Fatal("Waiter did not observe the checkpoint")
	}
}

// The property Waiter exists for: a checkpoint the host passes between arming and receiving is still observed.
// This test cannot be written against the blocking Wait - there the receive IS the arming, so the host's arrival
// would be missed and the rendezvous would hang.
func TestSeamster_WaiterArmedBeforeArrivalIsNotMissed(t *testing.T) {
	s := New(true)
	reached := s.Waiter("cp")

	// The host arrives (and departs) entirely before anyone receives.
	s.Checkpoint(context.Background(), "cp")
	time.Sleep(10 * time.Millisecond)

	select {
	case <-reached:
	default:
		t.Fatal("a checkpoint reached after arming but before receiving was lost")
	}
}

// A disabled Seamster must never block a receive, so host code carrying a wait cannot wedge in production.
func TestSeamster_WaiterOnDisabledDoesNotBlock(t *testing.T) {
	s := New(false)
	select {
	case <-s.Waiter("cp"):
	case <-time.After(time.Second):
		t.Fatal("Waiter blocked on a disabled Seamster")
	}
}

// Wait must end on ctx rather than hang when the host never arrives, and must say which happened.
func TestSeamster_WaitAbortsOnContext(t *testing.T) {
	s := New(true)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if s.Wait(ctx, "never") {
		t.Fatal("Wait reported an arrival that never happened")
	}
	// An arrival still reports true even on an already-cancelled ctx. A plain two-case select would pick at
	// random here and turn a checkpoint the host DID reach into an intermittent miss.
	s.Break("cp")
	go s.Checkpoint(context.Background(), "cp")
	for s.Visits("cp") == 0 {
		time.Sleep(time.Millisecond)
	}
	if !s.Wait(ctx, "cp") {
		t.Fatal("Wait reported a miss for a checkpoint the host had reached")
	}
	s.Resume("cp")
}

func TestSeamster_WaitTimeoutBoundsTheWait(t *testing.T) {
	s := New(true)
	if s.WaitTimeout(context.Background(), "never", 20*time.Millisecond) {
		t.Fatal("WaitTimeout reported an arrival that never happened")
	}
	// A disabled Seamster has nothing to wait for, so it reports arrival immediately rather than burning the
	// timeout - host code carrying a wait must not stall in production.
	if !New(false).WaitTimeout(context.Background(), "never", time.Hour) {
		t.Fatal("WaitTimeout on a disabled Seamster did not report immediately")
	}
}

// Names built for different entities are independent keys, and firing the entity-specific one does not wake a
// waiter armed on the broad one - the same contract faults carry, so the seams are reasoned about alike.
func TestSeamster_CheckpointNamesAreIndependent(t *testing.T) {
	s := New(true)
	ctx := context.Background()

	broad := s.Waiter("stopped")
	other := s.Waiter(stopName("flow-2"))
	target := s.Waiter(stopName("flow-1"))

	s.Checkpoint(ctx, stopName("flow-1"))

	select {
	case <-target:
	default:
		t.Fatal("a waiter armed on the fired name was not woken")
	}
	select {
	case <-other:
		t.Fatal("a waiter armed on a different name was woken")
	default:
	}
	select {
	case <-broad:
		t.Fatal("a waiter on the broad name was woken by an entity-specific fire")
	default:
	}

	// Visits counts per key, so the entity-specific arrival is invisible to the broad counter.
	if got := s.Visits(stopName("flow-1")); got != 1 {
		t.Fatalf("expected 1 visit on the fired name, got %d", got)
	}
	if got := s.Visits("stopped"); got != 0 {
		t.Fatalf("expected 0 visits on the broad name, got %d", got)
	}
}

func TestSeamster_BreakpointFreezeAndRelease(t *testing.T) {
	s := New(true)
	s.Break("cp")

	frozen := make(chan struct{})
	released := make(chan struct{})
	go func() {
		close(frozen)
		s.Checkpoint(context.Background(), "cp") // blocks until cleared
		close(released)
	}()

	<-frozen
	// Wait must return once the host is frozen at the breakpoint, even racing arrival.
	s.Wait(context.Background(), "cp")

	select {
	case <-released:
		t.Fatal("host proceeded past the breakpoint before it was cleared")
	case <-time.After(20 * time.Millisecond):
	}

	s.Resume("cp")
	select {
	case <-released:
	case <-time.After(time.Second):
		t.Fatal("host did not proceed after the breakpoint was cleared")
	}
}

func TestSeamster_BreakpointHoldsConcurrentArrivals(t *testing.T) {
	s := New(true)
	s.Break("cp")

	const goroutines = 8
	released := make(chan struct{}, goroutines)
	var wg sync.WaitGroup
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.Checkpoint(context.Background(), "cp") // every arrival freezes, none panics on a double close
			released <- struct{}{}
		}()
	}

	// Wait returns as soon as the first of the fan-out arrives.
	s.Wait(context.Background(), "cp")
	select {
	case <-released:
		t.Fatal("a goroutine proceeded past the breakpoint before it was cleared")
	case <-time.After(20 * time.Millisecond):
	}

	// One Resume releases the whole fan-out.
	s.Resume("cp")
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("only %d of %d goroutines proceeded after the breakpoint was cleared", len(released), goroutines)
	}
	if got := s.Visits("cp"); got != goroutines {
		t.Fatalf("expected %d visits, got %d", goroutines, got)
	}
}

func TestSeamster_BreakRearmKeepsHeldArrivals(t *testing.T) {
	s := New(true)
	s.Break("cp")

	// The host's ctx never ends, so only Resume can release it.
	released := make(chan struct{})
	go func() {
		s.Checkpoint(context.Background(), "cp")
		close(released)
	}()
	if !s.WaitTimeout(context.Background(), "cp", time.Second) {
		t.Fatal("host never reached the breakpoint")
	}

	// Re-arming while the host is held must not orphan it, and the arrival must still be visible as held.
	s.Break("cp")
	select {
	case <-s.Waiter("cp"):
	default:
		t.Fatal("re-arming lost track of the arrival already held")
	}

	s.Resume("cp")
	select {
	case <-released:
	case <-time.After(time.Second):
		t.Fatal("Resume did not release a goroutine held before the breakpoint was re-armed")
	}
}

func TestSeamster_BreakpointForgetsAnArrivalThatLeft(t *testing.T) {
	s := New(true)
	s.Break("cp")

	ctx, cancel := context.WithCancel(context.Background())
	left := make(chan struct{})
	go func() {
		s.Checkpoint(ctx, "cp")
		close(left)
	}()
	if !s.WaitTimeout(context.Background(), "cp", time.Second) {
		t.Fatal("host never reached the breakpoint")
	}
	cancel()
	select {
	case <-left:
	case <-time.After(time.Second):
		t.Fatal("host did not leave the breakpoint on ctx cancellation")
	}

	// Still armed, but holding nothing: a rendezvous must wait for the next arrival, for both a plain one and a
	// re-armed one, rather than report the arrival that left.
	select {
	case <-s.Waiter("cp"):
		t.Fatal("a rendezvous reported a hold after the only held arrival left")
	default:
	}
	s.Break("cp")
	select {
	case <-s.Waiter("cp"):
		t.Fatal("a rendezvous reported a hold after the only held arrival left")
	default:
	}

	// The breakpoint still holds the next arrival.
	released := make(chan struct{})
	go func() {
		s.Checkpoint(context.Background(), "cp")
		close(released)
	}()
	if !s.WaitTimeout(context.Background(), "cp", time.Second) {
		t.Fatal("next arrival never reached the breakpoint")
	}
	select {
	case <-released:
		t.Fatal("next arrival proceeded past the breakpoint before Resume")
	case <-time.After(20 * time.Millisecond):
	}
	s.Resume("cp")
	select {
	case <-released:
	case <-time.After(time.Second):
		t.Fatal("Resume did not release the next arrival")
	}
}

func TestSeamster_PerEntityBreakpointsOrderConcurrentArrivals(t *testing.T) {
	s := New(true)
	ctx := context.Background()

	var mu sync.Mutex
	var history []string
	record := func(entry string) {
		mu.Lock()
		history = append(history, entry)
		mu.Unlock()
	}
	// The host: two branches run the same code concurrently, each passing checkpoints named for itself.
	branch := func(name string) {
		s.Checkpoint(ctx, commitName(name))
		record(name)
		s.Checkpoint(ctx, committedName(name))
	}

	s.Break(commitName("L"))
	s.Break(commitName("R"))
	go branch("R")
	go branch("L")
	if !s.WaitTimeout(ctx, commitName("L"), time.Second) || !s.WaitTimeout(ctx, commitName("R"), time.Second) {
		t.Fatal("both branches should be held before their commit")
	}
	record("op") // the racing operation lands while both branches are held

	// Release L alone and wait for it to finish; R stays held throughout, so nothing it does can interleave.
	committed := s.Waiter(committedName("L")) // armed before the Resume that triggers it
	s.Resume(commitName("L"))
	select {
	case <-committed:
	case <-time.After(time.Second):
		t.Fatal("L did not commit after it was released")
	}
	select {
	case <-s.Waiter(commitName("R")): // closed only while R is held there
	default:
		t.Fatal("releasing L also released R")
	}
	committed = s.Waiter(committedName("R"))
	s.Resume(commitName("R"))
	select {
	case <-committed:
	case <-time.After(time.Second):
		t.Fatal("R did not commit after it was released")
	}

	mu.Lock()
	defer mu.Unlock()
	if want := []string{"op", "L", "R"}; !slices.Equal(history, want) {
		t.Fatalf("expected history %v, got %v", want, history)
	}
}

func TestSeamster_VisitsCountsCheckpointArrivals(t *testing.T) {
	s := New(true)
	ctx := context.Background()

	if got := s.Visits("cp"); got != 0 {
		t.Fatalf("expected 0 visits before any arrival, got %d", got)
	}
	for i := 1; i <= 3; i++ {
		s.Checkpoint(ctx, "cp")
		if got := s.Visits("cp"); got != i {
			t.Fatalf("after %d arrivals expected %d visits, got %d", i, i, got)
		}
	}
	// Distinct names count independently, and reading does not consume.
	if got := s.Visits("other"); got != 0 {
		t.Fatalf("unrelated checkpoint should have 0 visits, got %d", got)
	}
	if got := s.Visits("cp"); got != 3 {
		t.Fatalf("Visits is a passive read; expected 3 still, got %d", got)
	}

	// A visit is counted even when the arrival then blocks on a breakpoint.
	s.Break("cp")
	go s.Checkpoint(ctx, "cp")         // reaches the checkpoint (counted), then blocks
	s.Wait(context.Background(), "cp") // returns once frozen at the breakpoint
	if got := s.Visits("cp"); got != 4 {
		t.Fatalf("a breakpoint-blocked arrival should still count; expected 4, got %d", got)
	}
	s.Resume("cp")

	// Disabled Seamster counts nothing.
	d := New(false)
	d.Checkpoint(ctx, "cp")
	if got := d.Visits("cp"); got != 0 {
		t.Fatalf("disabled Seamster should report 0 visits, got %d", got)
	}
}

func TestSeamster_CheckpointReleasesOnContextCancel(t *testing.T) {
	s := New(true)
	s.Break("cp")
	ctx, cancel := context.WithCancel(context.Background())

	returned := make(chan struct{})
	go func() {
		s.Checkpoint(ctx, "cp")
		close(returned)
	}()
	// Never clear the breakpoint; cancelling ctx must unwedge the host.
	time.Sleep(10 * time.Millisecond)
	cancel()
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("Checkpoint did not return on context cancellation")
	}
	s.Resume("cp")
}

func TestSeamster_ConcurrentArmAndConsult(t *testing.T) {
	// Exercised under -race: arming and consulting from many goroutines must not race.
	s := New(true)
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(3)
		go func() { defer wg.Done(); s.Inject("boom") }()
		go func() { defer wg.Done(); s.IsFault("boom") }()
		go func() { defer wg.Done(); s.Trips("boom") }()
	}
	wg.Wait()
}

func TestSeamster_CaptureReadsTheRecordedValue(t *testing.T) {
	s := New(true)

	// Nothing recorded yet: ok distinguishes an unreached site from a recorded zero value.
	if _, ok := s.Capture("band"); ok {
		t.Fatal("Capture reported a value for a variable never recorded")
	}
	s.Variable("band", 0)
	v, ok := s.Capture("band")
	if !ok {
		t.Fatal("Capture did not report a recorded zero value")
	}
	if v.(int) != 0 {
		t.Fatalf("expected the recorded 0, got %v", v)
	}

	// Reading is passive: it consumes nothing and can be repeated.
	if _, ok := s.Capture("band"); !ok {
		t.Fatal("Capture consumed the recording")
	}
	// Distinct names are independent.
	if _, ok := s.Capture("other"); ok {
		t.Fatal("unrelated variable reported a value")
	}
}

func TestSeamster_VariableOverwritesRatherThanAccumulates(t *testing.T) {
	s := New(true)
	// A recording site on a hot path records on every pass; only the last value survives.
	for i := range 1000 {
		s.Variable("band", i)
	}
	v, ok := s.Capture("band")
	if !ok {
		t.Fatal("no value recorded")
	}
	if v.(int) != 999 {
		t.Fatalf("expected the last recorded value 999, got %v", v)
	}
	// One key, one entry - the cost is bounded by distinct keys, not by how often the site runs.
	s.mu.Lock()
	n := len(s.variables)
	s.mu.Unlock()
	if n != 1 {
		t.Fatalf("expected 1000 recordings to hold 1 entry, got %d", n)
	}
}

func TestSeamster_VariableNamesAreIndependent(t *testing.T) {
	s := New(true)
	bandOf := func(shard string) string { return "band:" + shard }
	s.Variable("band", "broad")
	s.Variable(bandOf("1"), "one")
	s.Variable(bandOf("2"), "two")

	for _, tc := range []struct {
		name string
		want string
	}{
		{"band", "broad"},
		{bandOf("1"), "one"},
		{bandOf("2"), "two"},
		{"band:2", "two"}, // the string is the identity, whatever built it
	} {
		v, ok := s.Capture(tc.name)
		if !ok {
			t.Fatalf("no value recorded under %v", tc.want)
		}
		if v.(string) != tc.want {
			t.Fatalf("expected %q, got %q", tc.want, v)
		}
	}
	if _, ok := s.Capture(bandOf("3")); ok {
		t.Fatal("an unrecorded name reported a value")
	}
}

func TestSeamster_VariableOnDisabledRecordsNothing(t *testing.T) {
	d := New(false)
	d.Variable("band", 7)
	v, ok := d.Capture("band")
	if ok {
		t.Fatal("disabled Seamster reported a recorded variable")
	}
	if v != nil {
		t.Fatalf("disabled Capture should yield a nil value, got %v", v)
	}
}

func TestSeamster_VariableCapturedUnderABreakpoint(t *testing.T) {
	// The composition the variable seam relies on instead of owning a rendezvous: a checkpoint beside the
	// recording site orders the capture against the host, so an intermediate value a later pass would
	// overwrite is read while the host is held.
	s := New(true)
	ctx := context.Background()
	s.Break("recorded")

	go func() {
		for i := range 3 {
			s.Variable("band", i)
			s.Checkpoint(ctx, "recorded") // freezes here on the first pass, holding band=0
		}
	}()

	if !s.WaitTimeout(ctx, "recorded", time.Second) {
		t.Fatal("host never reached the checkpoint beside the recording site")
	}
	v, ok := s.Capture("band")
	if !ok {
		t.Fatal("no value recorded by the time the host froze")
	}
	if v.(int) != 0 {
		t.Fatalf("expected the intermediate value 0 while frozen, got %v", v)
	}
	s.Resume("recorded")
}

func TestSeamster_ConcurrentRecordAndCapture(t *testing.T) {
	// Exercised under -race: recording and capturing from many goroutines must not race. Scalars only - a
	// recorded reference would race on its pointee, which this guard cannot cover.
	s := New(true)
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(2)
		go func() { defer wg.Done(); s.Variable("band", i) }()
		go func() { defer wg.Done(); s.Capture("band") }()
	}
	wg.Wait()
}
