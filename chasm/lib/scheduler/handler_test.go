package scheduler_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/scheduler"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/common/log"
	legacyscheduler "go.temporal.io/server/service/worker/scheduler"
	"go.temporal.io/testx/protorequire"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func runSentinelHandlerTestCase(
	t *testing.T,
	callFn func(sentinel *scheduler.Scheduler, ctx chasm.MutableContext, specBuilder *legacyscheduler.SpecBuilder) error,
) {
	sentinel, ctx, _ := setupSentinelForTest(t)
	specBuilder := newLegacySpecBuilder(0, 0)

	err := callFn(sentinel, ctx, specBuilder)

	require.Error(t, err)
	var notFoundErr *serviceerror.NotFound
	require.ErrorAs(t, err, &notFoundErr, "expected NotFound error for sentinel")
}

func TestSentinelHandler_DescribeSchedule(t *testing.T) {
	runSentinelHandlerTestCase(t, func(sentinel *scheduler.Scheduler, ctx chasm.MutableContext, specBuilder *legacyscheduler.SpecBuilder) error {
		_, err := sentinel.Describe(ctx, &schedulerpb.DescribeScheduleRequest{
			NamespaceId: namespaceID,
			FrontendRequest: &workflowservice.DescribeScheduleRequest{
				Namespace:  namespace,
				ScheduleId: scheduleID,
			},
		}, specBuilder)
		return err
	})
}

func TestSentinelHandler_ListScheduleMatchingTimes(t *testing.T) {
	runSentinelHandlerTestCase(t, func(sentinel *scheduler.Scheduler, ctx chasm.MutableContext, specBuilder *legacyscheduler.SpecBuilder) error {
		_, err := sentinel.ListMatchingTimes(ctx, &schedulerpb.ListScheduleMatchingTimesRequest{
			NamespaceId: namespaceID,
			FrontendRequest: &workflowservice.ListScheduleMatchingTimesRequest{
				Namespace:  namespace,
				ScheduleId: scheduleID,
				StartTime:  timestamppb.Now(),
				EndTime:    timestamppb.Now(),
			},
		}, specBuilder)
		return err
	})
}

func TestSentinelHandler_UpdateSchedule(t *testing.T) {
	runSentinelHandlerTestCase(t, func(sentinel *scheduler.Scheduler, ctx chasm.MutableContext, _ *legacyscheduler.SpecBuilder) error {
		_, err := sentinel.Update(ctx, &schedulerpb.UpdateScheduleRequest{
			NamespaceId: namespaceID,
			FrontendRequest: &workflowservice.UpdateScheduleRequest{
				Namespace:  namespace,
				ScheduleId: scheduleID,
			},
		})
		return err
	})
}

func TestSentinelHandler_PatchSchedule(t *testing.T) {
	runSentinelHandlerTestCase(t, func(sentinel *scheduler.Scheduler, ctx chasm.MutableContext, _ *legacyscheduler.SpecBuilder) error {
		_, err := sentinel.Patch(ctx, &schedulerpb.PatchScheduleRequest{
			NamespaceId: namespaceID,
			FrontendRequest: &workflowservice.PatchScheduleRequest{
				Namespace:  namespace,
				ScheduleId: scheduleID,
			},
		})
		return err
	})
}

func TestSentinelHandler_DeleteSchedule(t *testing.T) {
	runSentinelHandlerTestCase(t, func(sentinel *scheduler.Scheduler, ctx chasm.MutableContext, _ *legacyscheduler.SpecBuilder) error {
		_, err := sentinel.Delete(ctx, &schedulerpb.DeleteScheduleRequest{
			NamespaceId: namespaceID,
			FrontendRequest: &workflowservice.DeleteScheduleRequest{
				Namespace:  namespace,
				ScheduleId: scheduleID,
			},
		})
		return err
	})
}

func TestSentinelHandler_MigrateToWorkflow(t *testing.T) {
	runSentinelHandlerTestCase(t, func(sentinel *scheduler.Scheduler, ctx chasm.MutableContext, _ *legacyscheduler.SpecBuilder) error {
		_, err := sentinel.MigrateToWorkflow(ctx, &schedulerpb.MigrateToWorkflowRequest{
			NamespaceId: namespaceID,
			ScheduleId:  scheduleID,
		})
		return err
	})
}

func TestHandler_CreateSchedule_Sentinel(t *testing.T) {
	logger := log.NewTestLogger()
	h := scheduler.NewTestHandler(logger)
	_, engineCtx := newTestEngineContext(t, logger)
	_, err := chasm.StartExecution(
		engineCtx,
		chasm.ExecutionKey{
			NamespaceID: namespaceID,
			BusinessID:  scheduleID,
		},
		func(ctx chasm.MutableContext, _ struct{}) (*scheduler.Scheduler, error) {
			return scheduler.NewSentinel(ctx, namespace, namespaceID, scheduleID), nil
		},
		struct{}{},
	)
	require.NoError(t, err)

	_, err = h.CreateSchedule(engineCtx, &schedulerpb.CreateScheduleRequest{
		NamespaceId: namespaceID,
		FrontendRequest: &workflowservice.CreateScheduleRequest{
			ScheduleId: scheduleID,
		},
	})

	require.ErrorIs(t, err, scheduler.ErrSentinel)
}

func TestHandler_CreateFromMigrationState_Sentinel(t *testing.T) {
	logger := log.NewTestLogger()
	h := scheduler.NewTestHandler(logger)
	_, engineCtx := newTestEngineContext(t, logger)
	_, err := chasm.StartExecution(
		engineCtx,
		chasm.ExecutionKey{
			NamespaceID: namespaceID,
			BusinessID:  scheduleID,
		},
		func(ctx chasm.MutableContext, _ struct{}) (*scheduler.Scheduler, error) {
			return scheduler.NewSentinel(ctx, namespace, namespaceID, scheduleID), nil
		},
		struct{}{},
	)
	require.NoError(t, err)

	_, err = h.TestCreateFromMigrationState(engineCtx, &schedulerpb.CreateFromMigrationStateRequest{
		NamespaceId: namespaceID,
		State: &schedulerpb.SchedulerMigrationState{
			SchedulerState: &schedulerpb.SchedulerState{
				ScheduleId: scheduleID,
			},
		},
	})

	require.Error(t, err)
	require.ErrorIs(t, err, scheduler.ErrSentinelBlocked)
	var unavailableErr *serviceerror.Unavailable
	require.ErrorAs(t, err, &unavailableErr)
}

func TestHandler_MigrateToWorkflow_Sentinel(t *testing.T) {
	logger := log.NewTestLogger()
	h := scheduler.NewTestHandler(logger)
	_, engineCtx := newTestEngineContext(t, logger)
	_, err := chasm.StartExecution(
		engineCtx,
		chasm.ExecutionKey{
			NamespaceID: namespaceID,
			BusinessID:  scheduleID,
		},
		func(ctx chasm.MutableContext, _ struct{}) (*scheduler.Scheduler, error) {
			return scheduler.NewSentinel(ctx, namespace, namespaceID, scheduleID), nil
		},
		struct{}{},
	)
	require.NoError(t, err)

	_, err = h.TestMigrateToWorkflow(engineCtx, &schedulerpb.MigrateToWorkflowRequest{
		NamespaceId: namespaceID,
		ScheduleId:  scheduleID,
	})

	require.Error(t, err)
	require.ErrorIs(t, err, scheduler.ErrSentinelBlocked)
	var unavailableErr *serviceerror.Unavailable
	require.ErrorAs(t, err, &unavailableErr)
}

func TestHandler_PatchSchedule_DedupsRequestID(t *testing.T) {
	schedule := defaultSchedule()
	schedule.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL
	e := newSchedulerTestEngine(t, schedule)
	h := scheduler.NewTestHandler(e.logger)
	patch := func(requestID string) {
		_, err := h.PatchSchedule(e.engineCtx, &schedulerpb.PatchScheduleRequest{
			NamespaceId: namespaceID,
			FrontendRequest: &workflowservice.PatchScheduleRequest{
				Namespace:  namespace,
				ScheduleId: scheduleID,
				Patch: &schedulepb.SchedulePatch{
					TriggerImmediately: &schedulepb.TriggerImmediatelyRequest{},
				},
				RequestId: requestID,
			},
		})
		require.NoError(t, err)
	}
	// The test engine runs tasks inline, so each applied trigger has already become one buffered start.
	requireBufferedStarts := func(expected int) {
		require.NoError(t, e.readScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) error {
			require.Len(t, s.Invoker.Get(ctx).BufferedStarts, expected)
			return nil
		}))
	}

	patch("patch-1")
	requireBufferedStarts(1)

	patch("patch-1")
	requireBufferedStarts(1)

	patch("patch-2")
	requireBufferedStarts(2)

	// Requests without a request ID are never deduped.
	patch("")
	patch("")
	requireBufferedStarts(4)
}

func TestHandler_UpdateSchedule_DedupsRequestID(t *testing.T) {
	e := newSchedulerTestEngine(t, defaultSchedule())
	h := scheduler.NewTestHandler(e.logger)
	describeResp, err := h.DescribeSchedule(e.engineCtx, &schedulerpb.DescribeScheduleRequest{
		NamespaceId: namespaceID,
		FrontendRequest: &workflowservice.DescribeScheduleRequest{
			Namespace:  namespace,
			ScheduleId: scheduleID,
		},
	})
	require.NoError(t, err)
	conflictToken := describeResp.GetFrontendResponse().GetConflictToken()
	update := func(requestID string) error {
		_, err := h.UpdateSchedule(e.engineCtx, &schedulerpb.UpdateScheduleRequest{
			NamespaceId: namespaceID,
			FrontendRequest: &workflowservice.UpdateScheduleRequest{
				Namespace:     namespace,
				ScheduleId:    scheduleID,
				Schedule:      defaultSchedule(),
				ConflictToken: conflictToken,
				RequestId:     requestID,
			},
		})
		return err
	}

	require.NoError(t, update("update-1"))

	// The first update changed the conflict token, so only dedup lets the retry succeed.
	require.NoError(t, update("update-1"))

	require.ErrorIs(t, update("update-2"), scheduler.ErrConflictTokenMismatch)
}

func (e *schedulerTestEngine) requireVersions(t *testing.T, expected ...*schedulerpb.ScheduleVersion) {
	t.Helper()
	require.NoError(t, e.readScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) error {
		protorequire.ProtoSliceEqual(t, expected, storedVersions(s, ctx))
		return nil
	}))
}

func (e *schedulerTestEngine) deleteSchedule() error {
	_, err := scheduler.NewTestHandler(e.logger).DeleteSchedule(e.engineCtx, &schedulerpb.DeleteScheduleRequest{
		NamespaceId: namespaceID,
		FrontendRequest: &workflowservice.DeleteScheduleRequest{
			Namespace:  namespace,
			ScheduleId: scheduleID,
		},
	})
	return err
}

func (e *schedulerTestEngine) createSchedule(requestID string, schedule *schedulepb.Schedule, enableVersioning bool) error {
	_, err := scheduler.NewTestHandler(e.logger).CreateSchedule(e.engineCtx, &schedulerpb.CreateScheduleRequest{
		NamespaceId: namespaceID,
		FrontendRequest: &workflowservice.CreateScheduleRequest{
			Namespace:  namespace,
			ScheduleId: scheduleID,
			Schedule:   schedule,
			RequestId:  requestID,
		},
		EnableVersioning: enableVersioning,
	})
	return err
}

func (e *schedulerTestEngine) updateSchedule(t *testing.T, schedule *schedulepb.Schedule, enableVersioning bool) {
	t.Helper()
	_, err := scheduler.NewTestHandler(e.logger).UpdateSchedule(e.engineCtx, updateScheduleRequest(schedule, enableVersioning))
	require.NoError(t, err)
}

func deleteMarker(number int64, createTime time.Time) *schedulerpb.ScheduleVersion {
	return &schedulerpb.ScheduleVersion{
		Version:    number,
		CreateTime: timestamppb.New(createTime),
		Content: &schedulerpb.ScheduleVersion_CloseMarker{
			CloseMarker: &schedulerpb.CloseMarker{Kind: schedulerpb.CLOSE_KIND_DELETE},
		},
	}
}

func TestHandler_UpdateSchedule_RetryAddsOneVersion(t *testing.T) {
	t.Parallel()
	e := newSchedulerTestEngine(t, defaultSchedule())
	e.updateSchedule(t, defaultSchedule(), true)
	req := updateScheduleRequest(scheduleForVersions(), false)
	req.FrontendRequest.RequestId = "update-request"
	for range 2 {
		_, err := scheduler.NewTestHandler(e.logger).UpdateSchedule(e.engineCtx, req)
		require.NoError(t, err)
	}
	now := e.timeSource.Now()
	e.requireVersions(t, configVersion(1, now, defaultSchedule()), newestVersion(2, now))
}

func TestHandler_DeleteSchedule_AddsOneMarker(t *testing.T) {
	t.Parallel()
	e := newSchedulerTestEngine(t, defaultSchedule())
	e.updateSchedule(t, defaultSchedule(), true)
	e.updateSchedule(t, scheduleForVersions(), false)

	require.NoError(t, e.deleteSchedule())
	require.ErrorIs(t, e.deleteSchedule(), scheduler.ErrClosed)
	_, err := scheduler.NewTestHandler(e.logger).UpdateSchedule(e.engineCtx, updateScheduleRequest(defaultSchedule(), true))
	require.ErrorIs(t, err, scheduler.ErrClosed)

	now := e.timeSource.Now()
	e.requireVersions(t,
		configVersion(1, now, defaultSchedule()),
		newestVersion(2, now),
		deleteMarker(3, now),
	)

	require.NoError(t, e.createSchedule("create-again", defaultSchedule(), true))
	e.requireVersions(t,
		configVersion(1, now, defaultSchedule()),
		configVersion(2, now, scheduleForVersions()),
		deleteMarker(3, now),
		newestVersion(4, now),
	)
}

func TestHandler_DeleteSchedule_DropsNoVersions(t *testing.T) {
	t.Parallel()
	e := newSchedulerTestEngine(t, defaultSchedule())
	e.updateSchedule(t, defaultSchedule(), true)
	for i := range 12 {
		e.updateSchedule(t, scheduleWithInput(time.Hour+time.Duration(i)*time.Minute, 1), false)
	}
	require.NoError(t, e.deleteSchedule())
	require.NoError(t, e.readScheduler(func(s *scheduler.Scheduler, _ chasm.Context) error {
		require.Equal(t, []int64{3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14}, versionNumbers(s))
		return nil
	}))
}

func TestHandler_DeleteSchedule_UnversionedAddsNoMarker(t *testing.T) {
	t.Parallel()
	e := newSchedulerTestEngine(t, defaultSchedule())
	require.NoError(t, e.deleteSchedule())
	e.requireVersions(t)
}

func TestHandler_CreateSchedule_ContinuesVersions(t *testing.T) {
	t.Parallel()
	optInWithUpdates := func(updates int) func(*testing.T, *schedulerTestEngine) {
		return func(t *testing.T, e *schedulerTestEngine) {
			e.updateSchedule(t, defaultSchedule(), true)
			for i := range updates {
				e.updateSchedule(t, scheduleWithInput(time.Hour+time.Duration(i)*time.Minute, 1), false)
			}
		}
	}
	deleteSchedule := func(t *testing.T, e *schedulerTestEngine) {
		require.NoError(t, e.deleteSchedule())
	}
	closeWhenIdle := func(t *testing.T, e *schedulerTestEngine) {
		require.NoError(t, e.updateScheduler(func(s *scheduler.Scheduler, ctx chasm.MutableContext) error {
			return newIdleHandler(time.Minute).Execute(ctx, s, chasm.TaskAttributes{}, &schedulerpb.SchedulerIdleTask{})
		}))
	}

	tests := []struct {
		name             string
		before           []func(*testing.T, *schedulerTestEngine)
		enableVersioning bool
		expected         []int64
	}{
		{
			name:             "after a delete",
			before:           []func(*testing.T, *schedulerTestEngine){optInWithUpdates(1), deleteSchedule},
			enableVersioning: true,
			expected:         []int64{1, 2, 3, 4},
		},
		{
			name:             "after an idle close",
			before:           []func(*testing.T, *schedulerTestEngine){optInWithUpdates(1), closeWhenIdle},
			enableVersioning: true,
			expected:         []int64{1, 2, 3},
		},
		{
			name:             "past the limits",
			before:           []func(*testing.T, *schedulerTestEngine){optInWithUpdates(12), deleteSchedule},
			enableVersioning: true,
			expected:         []int64{5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15},
		},
		{
			name:             "after an unversioned schedule",
			before:           []func(*testing.T, *schedulerTestEngine){deleteSchedule},
			enableVersioning: true,
			expected:         []int64{1},
		},
		{
			name:     "without the opt-in",
			before:   []func(*testing.T, *schedulerTestEngine){optInWithUpdates(1), deleteSchedule},
			expected: []int64{1, 2, 3, 4},
		},
		{
			name:   "without the opt-in after an unversioned schedule",
			before: []func(*testing.T, *schedulerTestEngine){deleteSchedule},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newSchedulerTestEngine(t, defaultSchedule())
			for _, step := range tc.before {
				step(t, e)
			}

			for range 2 {
				require.NoError(t, e.createSchedule("create-again", scheduleForVersions(), tc.enableVersioning))
				require.NoError(t, e.readScheduler(func(s *scheduler.Scheduler, ctx chasm.Context) error {
					require.False(t, s.GetClosed())
					require.Equal(t, tc.expected, versionNumbers(s))
					if len(tc.expected) == 0 {
						require.Equal(t, schedulerpb.VERSIONING_STATE_UNSPECIFIED, s.GetVersioning())
						require.Zero(t, s.GetCurrentVersion())
						return nil
					}
					require.Equal(t, schedulerpb.VERSIONING_STATE_ENABLED, s.GetVersioning())
					newest := tc.expected[len(tc.expected)-1]
					require.Equal(t, newest, s.GetCurrentVersion())
					protorequire.ProtoEqual(t, newestVersion(newest, e.timeSource.Now()), s.Versions[newest].Get(ctx).ScheduleVersion)
					return nil
				}))
			}
		})
	}
}

func TestHandler_CreateSchedule_KeepsVersionsOfOpenSchedule(t *testing.T) {
	t.Parallel()
	e := newSchedulerTestEngine(t, defaultSchedule())
	e.updateSchedule(t, defaultSchedule(), true)
	e.updateSchedule(t, scheduleForVersions(), false)

	var alreadyExists *serviceerror.AlreadyExists
	require.ErrorAs(t, e.createSchedule("create-again", defaultSchedule(), true), &alreadyExists)
	now := e.timeSource.Now()
	e.requireVersions(t, configVersion(1, now, defaultSchedule()), newestVersion(2, now))
}
