package schedulertest_test

import (
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/scheduler"
	"go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/chasm/lib/scheduler/schedulertest"
	"go.temporal.io/server/common"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"pgregory.net/rapid"
)

// Invariant violations go through *rapid.T so rapid can shrink them.
func TestSchedulerProperties(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		start := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
		// A small IdleTime lets fire-time gaps cross the idle window; the 7d default never does.
		idle := rapid.SampledFrom([]time.Duration{10 * time.Minute, time.Hour, 2 * time.Hour}).Draw(rt, "idleTime")
		sched := drawSchedule(rt, start, idle)
		maxPastVersions := rapid.IntRange(1, 10).Draw(rt, "maxPastVersions")

		d := schedulertest.NewDriver(t,
			schedulertest.WithStartTime(start),
			schedulertest.WithSchedule(sched),
			schedulertest.WithConfig(configWith(func(tw *scheduler.Tweakables) {
				tw.IdleTime = idle
				tw.MaxPastVersions = maxPastVersions
			})),
			// Past an idle window of lag, V1 and V2 both close with the start still buffered.
			schedulertest.WithMaxSideEffectLag(idle/2),
			schedulertest.WithMaxRunDuration(idle/2),
		)
		checkInvariants := checkInvariantsIgnoringKnownBugs(rt)
		checkVersions := checkVersionInvariants(rt, maxPastVersions)
		hook := func(d *schedulertest.Driver) {
			checkInvariants(d)
			checkVersions(d)
		}
		d.AfterStep = hook

		hook(d)

		numOps := rapid.IntRange(1, 60).Draw(rt, "numOps")
		for range numOps {
			// Bias toward stepping; pure steps let InvokerExecuteTask lag behind generator and idle tasks.
			op := rapid.SampledFrom([]string{
				"step", "step", "pure", "pure", "sideEffect", "complete",
				"pause", "unpause", "trigger", "update", "restoreVersion", "turnVersioningOn", "suspendVersioning",
			}).Draw(rt, "op")

			switch op {
			case "step":
				d.Step()
			case "pure":
				d.StepPure()
			case "sideEffect":
				d.StepSideEffect()
			case "complete":
				d.CompleteWorkflow()
			case "pause":
				_ = d.Pause()
			case "unpause":
				_ = d.Unpause()
			case "trigger":
				_ = d.TriggerImmediately()
			case "update":
				requireUpdatedOrClosed(rt, d.Update(drawSchedule(rt, d.Now(), idle)))
			case "restoreVersion":
				if config := newestPastConfig(d); config != nil {
					requireUpdatedOrClosed(rt, d.Update(config))
				}
			case "turnVersioningOn":
				requireUpdatedOrClosed(rt, d.TurnVersioningOn())
			case "suspendVersioning":
				requireUpdatedOrClosed(rt, d.SuspendVersioning())
			default:
				rt.Fatalf("unhandled op %q", op)
			}
		}
	})
}

func requireUpdatedOrClosed(rt *rapid.T, err error) {
	rt.Helper()
	if err != nil && !errors.Is(err, scheduler.ErrClosed) {
		rt.Fatalf("update failed: %v", err)
	}
}

func drawSchedule(rt *rapid.T, start time.Time, idle time.Duration) *schedulepb.Schedule {
	s := schedulertest.DefaultSchedule()

	intervalSec := rapid.SampledFrom([]int64{10, 30, 60, 300, 3600, 3 * 3600}).Draw(rt, "intervalSec")
	interval := time.Duration(intervalSec) * time.Second
	s.Spec.Interval[0].Interval = durationpb.New(interval)

	if jitterSec := rapid.SampledFrom([]int64{0, 1, 5, 30}).Draw(rt, "jitterSec"); jitterSec > 0 {
		s.Spec.Jitter = durationpb.New(time.Duration(jitterSec) * time.Second)
	}

	if catchupSec := rapid.SampledFrom([]int64{60, 300, 3600}).Draw(rt, "catchupSec"); catchupSec > 0 {
		s.Policies.CatchupWindow = durationpb.New(time.Duration(catchupSec) * time.Second)
	}

	s.Policies.OverlapPolicy = rapid.SampledFrom([]enumspb.ScheduleOverlapPolicy{
		enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
		enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE,
		enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
		enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
	}).Draw(rt, "overlapPolicy")

	switch rapid.SampledFrom([]string{"forever", "endTime", "oneShot"}).Draw(rt, "shape") {
	case "endTime":
		n := rapid.IntRange(1, 4).Draw(rt, "firesBeforeEnd")
		s.Spec.EndTime = timestamppb.New(start.Add(time.Duration(n)*interval + time.Second))
	case "oneShot":
		offset := rapid.SampledFrom([]time.Duration{
			idle / 2, idle - time.Minute, idle, idle + time.Minute, 3 * idle,
		}).Draw(rt, "oneShotOffset")
		s.Spec.Interval[0].Interval = durationpb.New(time.Hour)
		s.Spec.Interval[0].Phase = durationpb.New(offset % time.Hour)
		s.Spec.StartTime = timestamppb.New(start.Add(offset))
		s.Spec.EndTime = timestamppb.New(start.Add(offset + time.Minute))
	default:
	}

	if rapid.Bool().Draw(rt, "paused") {
		s.State.Paused = true
	}
	if rapid.Bool().Draw(rt, "limited") {
		s.State.LimitedActions = true
		s.State.RemainingActions = int64(rapid.IntRange(0, 5).Draw(rt, "remainingActions"))
	}

	return s
}

func newestPastConfig(d *schedulertest.Driver) *schedulepb.Schedule {
	var config *schedulepb.Schedule
	d.ReadScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) {
		for _, number := range slices.Sorted(maps.Keys(s.Versions)) {
			if past := s.Versions[number].Get(ctx).GetConfig(); past != nil {
				config = common.CloneProto(past)
			}
		}
	})
	return config
}

func checkVersionInvariants(rt *rapid.T, maxPastVersions int) func(*schedulertest.Driver) {
	var newest int64
	var suspendedBefore bool
	var previousLive *schedulepb.Schedule
	configs := make(map[int64]*schedulepb.Schedule)
	markers := make(map[int64]*schedulerpb.ScheduleVersion)
	return func(d *schedulertest.Driver) {
		rt.Helper()
		d.ReadScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) {
			live := common.CloneProto(s.GetSchedule())
			live.State = nil
			liveChanged := !proto.Equal(previousLive, live)
			previousLive = live
			stored := slices.Sorted(maps.Keys(s.Versions))
			state, current := s.GetVersioning(), s.GetCurrentVersion()
			suspendedBefore = suspendedBefore || state == schedulerpb.VERSIONING_STATE_SUSPENDED

			if state == schedulerpb.VERSIONING_STATE_UNSPECIFIED {
				if current != 0 || len(stored) > 0 {
					rt.Fatalf("versioning was never on, but current version is %d and stored versions are %v", current, stored)
				}
				return
			}
			if !suspendedBefore {
				var expected []int64
				for number := max(1, current-int64(maxPastVersions)); number <= current; number++ {
					expected = append(expected, number)
				}
				if !slices.Equal(expected, stored) {
					rt.Fatalf("stored versions %v, want %v", stored, expected)
				}
			}
			if len(stored) > maxPastVersions+4 {
				rt.Fatalf("%d stored versions with a limit of %d", len(stored), maxPastVersions)
			}

			previousNewest := newest
			newest = slices.Max(stored)
			if newest < previousNewest || newest > previousNewest+1 {
				rt.Fatalf("newest version went from %d to %d", previousNewest, newest)
			}
			var openMarkers, unset []int64
			for _, number := range stored {
				version := common.CloneProto(s.Versions[number].Get(ctx).ScheduleVersion)
				if marker := version.GetSuspendMarker(); marker != nil {
					if marker.GetResumeTime() == nil {
						openMarkers = append(openMarkers, number)
					}
					marker.ResumeTime = nil
					if number == newest && newest > previousNewest {
						markers[number] = version
					}
					if !proto.Equal(markers[number], version) {
						rt.Fatalf("marker %d is %v, but it was %v", number, version, markers[number])
					}
					continue
				}
				config := version.GetConfig()
				if config == nil {
					unset = append(unset, number)
					config = live
				}
				if number == newest && newest > previousNewest {
					configs[number] = common.CloneProto(config)
				}
				if !proto.Equal(configs[number], config) {
					rt.Fatalf("version %d is %v, but its config was %v", number, config, configs[number])
				}
			}

			if state == schedulerpb.VERSIONING_STATE_SUSPENDED {
				if !slices.Equal(openMarkers, []int64{newest}) {
					rt.Fatalf("suspended with newest version %d, but open markers are %v", newest, openMarkers)
				}
				if len(unset) > 0 && !slices.Equal(unset, []int64{current}) {
					rt.Fatalf("versions %v store no config, but the current version is %d", unset, current)
				}
				return
			}
			if len(openMarkers) > 0 {
				rt.Fatalf("versioning is on, but markers %v are open", openMarkers)
			}
			if !slices.Equal(unset, []int64{current}) {
				rt.Fatalf("versions %v store no config, but the live version is %d", unset, current)
			}
			if liveChanged && current != newest {
				rt.Fatalf("config changed, but the live version is %d and the newest is %d", current, newest)
			}
		})
	}
}

// Ignores TestLedger_DeferredStartsStrandedByPausedCompletion; delete once that bug is fixed.
func checkInvariantsIgnoringKnownBugs(rt *rapid.T) func(*schedulertest.Driver) {
	var prev *schedulertest.Snapshot
	return func(d *schedulertest.Driver) {
		rt.Helper()
		cur := d.Snapshot()
		for _, v := range schedulertest.CheckInvariants(prev, cur) {
			if v.Name == "ledger-lost-start" && cur.RunningWorkflows == 0 &&
				cur.DeferredStarts == len(cur.PendingStarts) {
				continue
			}
			rt.Fatalf("scheduler invariant violation at step (now=%s): %s",
				cur.Now.Format("2006-01-02T15:04:05"), v)
		}
		prev = &cur
	}
}
