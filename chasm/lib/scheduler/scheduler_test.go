package scheduler_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	sdkpb "go.temporal.io/api/sdk/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	schedulespb "go.temporal.io/server/api/schedule/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/scheduler"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.temporal.io/server/common/testing/protorequire"
	"go.temporal.io/server/common/testing/testlogger"
	"go.temporal.io/server/service/history/tasks"
	legacyscheduler "go.temporal.io/server/service/worker/scheduler"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type contextWithTimeSkippingInfo struct {
	chasm.Context
	info *commonpb.TimeSkippingInfo
}

func (c contextWithTimeSkippingInfo) GetTimeSkippingInfo() *commonpb.TimeSkippingInfo {
	return c.info
}

func TestListInfo(t *testing.T) {
	scheduler, ctx, _ := setupSchedulerForTest(t)

	generator := scheduler.Generator.Get(ctx)
	expectedFutureTimes := []*timestamppb.Timestamp{timestamppb.Now(), timestamppb.Now()}
	generator.FutureActionTimes = expectedFutureTimes

	listInfo := scheduler.ListInfo(ctx)

	require.NotNil(t, listInfo)
	require.NotNil(t, listInfo.Spec)
	require.NotEmpty(t, listInfo.Spec.Interval)
	protorequire.ProtoEqual(t, listInfo.Spec.Interval[0], scheduler.Schedule.Spec.Interval[0])
	require.NotNil(t, listInfo.WorkflowType)
	require.NotEmpty(t, listInfo.FutureActionTimes)
	require.Equal(t, expectedFutureTimes, listInfo.FutureActionTimes)
}

func TestCreateScheduler_InitialPauseState(t *testing.T) {
	tests := []struct {
		name          string
		initialPaused bool
		patch         *schedulepb.SchedulePatch
		wantPaused    bool
		wantNotes     string
		wantToken     int64
	}{
		{
			name:       "pause",
			patch:      &schedulepb.SchedulePatch{Pause: "maintenance"},
			wantPaused: true,
			wantNotes:  "maintenance",
			wantToken:  legacyscheduler.InitialConflictToken,
		},
		{
			name:          "unpause",
			initialPaused: true,
			patch:         &schedulepb.SchedulePatch{Unpause: "resume"},
			wantPaused:    false,
			wantNotes:     "resume",
			wantToken:     legacyscheduler.InitialConflictToken,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			logger := testlogger.NewTestLogger(t, testlogger.FailOnExpectedErrorOnly)
			_, engineCtx := newTestEngineContext(t, logger)
			input := defaultSchedule()
			input.State.Paused = tc.initialPaused

			result, err := chasm.StartExecution(
				engineCtx,
				chasm.ExecutionKey{NamespaceID: namespaceID, BusinessID: scheduleID},
				scheduler.CreateScheduler,
				&schedulerpb.CreateScheduleRequest{
					NamespaceId: namespaceID,
					FrontendRequest: &workflowservice.CreateScheduleRequest{
						Namespace:    namespace,
						ScheduleId:   scheduleID,
						Schedule:     input,
						InitialPatch: tc.patch,
					},
				},
			)
			require.NoError(t, err)

			_, err = chasm.ReadComponent(
				engineCtx,
				chasm.NewComponentRef[*scheduler.Scheduler](result.ExecutionKey),
				func(sched *scheduler.Scheduler, _ chasm.Context, _ struct{}) (struct{}, error) {
					require.Equal(t, tc.wantPaused, sched.Schedule.State.Paused)
					require.Equal(t, tc.wantNotes, sched.Schedule.State.Notes)
					require.Equal(t, tc.wantToken, sched.ConflictToken)
					return struct{}{}, nil
				},
				struct{}{},
			)
			require.NoError(t, err)
		})
	}
}

func TestCreateScheduler_NoMigrationEvent(t *testing.T) {
	sched, ctx, _ := setupSchedulerForTest(t)

	require.Empty(t, sched.EventLog.Get(ctx).Events)
}

func TestTimeSkippingConfigWiring(t *testing.T) {
	ctx := &chasm.MockMutableContext{}
	initialConfig := &commonpb.TimeSkippingConfig{
		Enabled: true,
		FastForwardConfig: &commonpb.FastForwardConfig{
			Id:       "initial",
			Duration: durationpb.New(5 * time.Hour),
		},
	}
	input := defaultSchedule()
	input.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL

	sched, err := scheduler.NewScheduler(ctx, namespace, namespaceID, scheduleID, input, &schedulepb.SchedulePatch{TimeSkippingConfig: initialConfig})
	require.NoError(t, err)
	protorequire.ProtoEqual(t, initialConfig, ctx.TimeSkippingConfig)

	updatedConfig := &commonpb.TimeSkippingConfig{
		Enabled: true,
		FastForwardConfig: &commonpb.FastForwardConfig{
			Id:       "updated",
			Duration: durationpb.New(6 * time.Hour),
		},
	}
	updated := defaultSchedule()
	updated.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL
	_, err = sched.Update(ctx, &schedulerpb.UpdateScheduleRequest{
		FrontendRequest: &workflowservice.UpdateScheduleRequest{Schedule: updated},
	})
	require.NoError(t, err)
	protorequire.ProtoEqual(t, initialConfig, ctx.TimeSkippingConfig)

	_, err = sched.Patch(ctx, &schedulerpb.PatchScheduleRequest{
		FrontendRequest: &workflowservice.PatchScheduleRequest{
			Patch: &schedulepb.SchedulePatch{TimeSkippingConfig: updatedConfig},
		},
	})
	require.NoError(t, err)
	protorequire.ProtoEqual(t, updatedConfig, ctx.TimeSkippingConfig)

	_, err = sched.Patch(ctx, &schedulerpb.PatchScheduleRequest{
		FrontendRequest: &workflowservice.PatchScheduleRequest{Patch: &schedulepb.SchedulePatch{}},
	})
	require.NoError(t, err)
	protorequire.ProtoEqual(t, updatedConfig, ctx.TimeSkippingConfig)

	_, err = sched.Update(ctx, &schedulerpb.UpdateScheduleRequest{
		FrontendRequest: &workflowservice.UpdateScheduleRequest{Schedule: updated},
	})
	require.NoError(t, err)
	protorequire.ProtoEqual(t, updatedConfig, ctx.TimeSkippingConfig)
}

func TestIsExecutionSkippable(t *testing.T) {
	markGeneratorReady := func(sched *scheduler.Scheduler, ctx chasm.MutableContext) {
		sched.Generator.Get(ctx).LastProcessedTime = timestamppb.New(ctx.Now(sched))
	}

	t.Run("generator has not processed initial configuration", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)
		sched.Generator.Get(ctx).LastProcessedTime = nil
		require.Nil(t, sched.Generator.Get(ctx).GetLastProcessedTime())
		require.False(t, sched.IsExecutionSkippable(ctx))
	})

	t.Run("generator has not processed latest update", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)
		lastProcessedTime := ctx.Now(sched)
		sched.Generator.Get(ctx).LastProcessedTime = timestamppb.New(lastProcessedTime)
		sched.Info.UpdateTime = timestamppb.New(lastProcessedTime.Add(time.Second))
		require.False(t, sched.IsExecutionSkippable(ctx))
	})

	t.Run("idle", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)
		markGeneratorReady(sched, ctx)
		require.True(t, sched.IsExecutionSkippable(ctx))
	})

	for _, policy := range []enumspb.ScheduleOverlapPolicy{
		enumspb.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED,
		enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
		enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE,
		enumspb.SCHEDULE_OVERLAP_POLICY_BUFFER_ALL,
		enumspb.SCHEDULE_OVERLAP_POLICY_CANCEL_OTHER,
		enumspb.SCHEDULE_OVERLAP_POLICY_TERMINATE_OTHER,
	} {
		t.Run("running workflow blocks scheduler time/"+policy.String(), func(t *testing.T) {
			sched, ctx, _ := setupSchedulerForTest(t)
			markGeneratorReady(sched, ctx)
			sched.Invoker.Get(ctx).BufferedStarts = []*schedulespb.BufferedStart{{
				RequestId: "running", RunId: "run-id", OverlapPolicy: policy,
			}}
			require.False(t, sched.IsExecutionSkippable(ctx))
		})
	}

	t.Run("retained completed workflow does not block scheduler time", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)
		markGeneratorReady(sched, ctx)
		sched.Invoker.Get(ctx).BufferedStarts = []*schedulespb.BufferedStart{
			{RequestId: "completed", RunId: "completed-run-id", Completed: &schedulespb.CompletedResult{}},
		}
		require.True(t, sched.IsExecutionSkippable(ctx))
	})

	t.Run("incomplete entry blocks alongside retained completed entries", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)
		markGeneratorReady(sched, ctx)
		sched.Invoker.Get(ctx).BufferedStarts = []*schedulespb.BufferedStart{
			{RequestId: "completed", RunId: "completed-run-id", Completed: &schedulespb.CompletedResult{}},
			{RequestId: "pending"},
		}
		require.False(t, sched.IsExecutionSkippable(ctx))
	})

	t.Run("allow all preserves start-only lifecycle", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)
		markGeneratorReady(sched, ctx)
		startTime := timestamppb.New(ctx.Now(sched))
		invoker := sched.Invoker.Get(ctx)
		invoker.BufferedStarts = []*schedulespb.BufferedStart{{
			RequestId:     "allow-all",
			OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
		}}
		require.False(t, sched.IsExecutionSkippable(ctx))

		_, _, startOnlyActions := invoker.RecordExecuteResult(ctx, []*schedulespb.BufferedStart{{
			RequestId: "allow-all",
			RunId:     "run-id",
			StartTime: startTime,
		}}, nil)
		sched.RecordStartOnlyActions(ctx, startOnlyActions)

		require.Empty(t, invoker.GetBufferedStarts())
		require.Len(t, sched.Info.GetRecentActions(), 1)
		require.True(t, sched.IsExecutionSkippable(ctx))
	})

	t.Run("completed backfill stops blocking", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)
		markGeneratorReady(sched, ctx)
		sched.Backfillers["pending"] = chasm.NewComponentField(ctx, &scheduler.Backfiller{})
		require.False(t, sched.IsExecutionSkippable(ctx))
		delete(sched.Backfillers, "pending")
		require.True(t, sched.IsExecutionSkippable(ctx))
	})

	tests := []struct {
		name  string
		block func(*scheduler.Scheduler, chasm.MutableContext)
	}{
		{name: "paused", block: func(s *scheduler.Scheduler, _ chasm.MutableContext) { s.Schedule.State.Paused = true }},
		{name: "sentinel", block: func(s *scheduler.Scheduler, _ chasm.MutableContext) { s.Sentinel = true }},
		{name: "closed", block: func(s *scheduler.Scheduler, _ chasm.MutableContext) { s.Closed = true }},
		{name: "migration", block: func(s *scheduler.Scheduler, _ chasm.MutableContext) {
			s.WorkflowMigration = &schedulerpb.WorkflowMigrationState{}
		}},
		{name: "backfill", block: func(s *scheduler.Scheduler, ctx chasm.MutableContext) {
			s.Backfillers["pending"] = chasm.NewComponentField(ctx, &scheduler.Backfiller{})
		}},
		{name: "pending start", block: func(s *scheduler.Scheduler, ctx chasm.MutableContext) {
			s.Invoker.Get(ctx).BufferedStarts = []*schedulespb.BufferedStart{{RequestId: "pending"}}
		}},
		{name: "cancel", block: func(s *scheduler.Scheduler, ctx chasm.MutableContext) {
			s.Invoker.Get(ctx).CancelWorkflows = []*commonpb.WorkflowExecution{{WorkflowId: "wf"}}
		}},
		{name: "terminate", block: func(s *scheduler.Scheduler, ctx chasm.MutableContext) {
			s.Invoker.Get(ctx).TerminateWorkflows = []*commonpb.WorkflowExecution{{WorkflowId: "wf"}}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sched, ctx, _ := setupSchedulerForTest(t)
			markGeneratorReady(sched, ctx)
			tc.block(sched, ctx)
			require.False(t, sched.IsExecutionSkippable(ctx))
		})
	}
}

// recentActions() includes running starts, which retention doesn't bound, so the memo needs a hard cap.
func TestListInfo_RecentActionsCapped(t *testing.T) {
	sched, ctx, _ := setupSchedulerForTest(t)

	// Anchored in the past so the +i minute offsets stay before now.
	base := time.Now().UTC().Add(-time.Hour)
	// StartTimes are out of order to prove selection is by recency, not buffer position.
	order := []int{7, 2, 11, 0, 5, 9, 1, 8, 3, 10, 4, 6}
	var starts []*schedulespb.BufferedStart
	for _, i := range order {
		start := &schedulespb.BufferedStart{
			RequestId:  fmt.Sprintf("req-%d", i),
			WorkflowId: fmt.Sprintf("wf-%d", i),
			RunId:      fmt.Sprintf("run-%d", i),
			StartTime:  timestamppb.New(base.Add(time.Duration(i) * time.Minute)),
		}
		// The cap spans both completed and running starts.
		if i%2 == 0 {
			start.Completed = &schedulespb.CompletedResult{
				Status:    enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
				CloseTime: timestamppb.New(base.Add(time.Duration(i) * time.Minute)),
			}
		}
		starts = append(starts, start)
	}
	sched.Invoker.Get(ctx).BufferedStarts = starts

	listInfo := sched.ListInfo(ctx)

	require.Len(t, listInfo.RecentActions, 5)
	for idx, action := range listInfo.RecentActions {
		wantIdx := 7 + idx // most recent five: wf-7 .. wf-11
		require.Equal(t, fmt.Sprintf("wf-%d", wantIdx), action.GetStartWorkflowResult().GetWorkflowId())
	}
}

func TestDescribe_RecentActionsCappedAcrossSources(t *testing.T) {
	logger := testlogger.NewTestLogger(t, testlogger.FailOnExpectedErrorOnly)
	_, engineCtx := newTestEngineContext(t, logger)
	result, err := chasm.StartExecution(
		engineCtx,
		chasm.ExecutionKey{NamespaceID: namespaceID, BusinessID: scheduleID},
		scheduler.CreateScheduler,
		&schedulerpb.CreateScheduleRequest{
			NamespaceId: namespaceID,
			FrontendRequest: &workflowservice.CreateScheduleRequest{
				Namespace:  namespace,
				ScheduleId: scheduleID,
				Schedule:   defaultSchedule(),
			},
		},
	)
	require.NoError(t, err)

	rootRef := chasm.NewComponentRef[*scheduler.Scheduler](result.ExecutionKey)
	base := time.Date(2024, time.January, 1, 0, 0, 0, 0, time.UTC)
	_, _, err = chasm.UpdateComponent(engineCtx, rootRef,
		func(sched *scheduler.Scheduler, ctx chasm.MutableContext, _ struct{}) (struct{}, error) {
			invoker := sched.Invoker.Get(ctx)
			for i := range scheduler.RecentActionCount {
				storedTime := timestamppb.New(base.Add(time.Duration(2*i) * time.Minute))
				sched.Info.RecentActions = append(sched.Info.RecentActions, &schedulepb.ScheduleActionResult{
					ScheduleTime: storedTime,
					ActualTime:   storedTime,
					StartWorkflowResult: &commonpb.WorkflowExecution{
						WorkflowId: fmt.Sprintf("stored-workflow-%d", i),
						RunId:      fmt.Sprintf("stored-run-%d", i),
					},
				})

				trackedTime := timestamppb.New(base.Add(time.Duration(2*i+1) * time.Minute))
				invoker.BufferedStarts = append(invoker.BufferedStarts, &schedulespb.BufferedStart{
					WorkflowId: fmt.Sprintf("tracked-workflow-%d", i),
					RunId:      fmt.Sprintf("tracked-run-%d", i),
					StartTime:  trackedTime,
				})
			}
			return struct{}{}, nil
		}, struct{}{})
	require.NoError(t, err)

	_, err = chasm.ReadComponent(engineCtx, rootRef,
		func(sched *scheduler.Scheduler, ctx chasm.Context, _ struct{}) (struct{}, error) {
			response, err := sched.Describe(ctx, &schedulerpb.DescribeScheduleRequest{}, newLegacySpecBuilder(0, 0))
			require.NoError(t, err)
			actions := response.GetFrontendResponse().GetInfo().GetRecentActions()
			require.Len(t, actions, scheduler.RecentActionCount)
			for i, action := range actions {
				wantIndex := i/2 + scheduler.RecentActionCount/2
				if i%2 == 0 {
					require.Equal(t, fmt.Sprintf("stored-run-%d", wantIndex), action.GetStartWorkflowResult().GetRunId())
				} else {
					require.Equal(t, fmt.Sprintf("tracked-run-%d", wantIndex), action.GetStartWorkflowResult().GetRunId())
				}
			}
			return struct{}{}, nil
		}, struct{}{})
	require.NoError(t, err)
}

func TestCreateSchedulerFromMigration(t *testing.T) {
	now := time.Now().UTC()

	req := &schedulerpb.CreateFromMigrationStateRequest{
		NamespaceId: namespaceID,
		State: &schedulerpb.SchedulerMigrationState{
			SchedulerState: &schedulerpb.SchedulerState{
				Schedule:      defaultSchedule(),
				Info:          &schedulepb.ScheduleInfo{ActionCount: 10},
				Namespace:     namespace,
				NamespaceId:   namespaceID,
				ScheduleId:    scheduleID,
				ConflictToken: 42,
			},
			GeneratorState: &schedulerpb.GeneratorState{
				LastProcessedTime: timestamppb.New(now),
			},
			InvokerState: &schedulerpb.InvokerState{
				BufferedStarts: []*schedulespb.BufferedStart{
					{
						NominalTime:   timestamppb.New(now),
						ActualTime:    timestamppb.New(now),
						OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
						RequestId:     "req-1",
						WorkflowId:    "wf-1",
					},
					{
						NominalTime:   timestamppb.New(now.Add(time.Minute)),
						ActualTime:    timestamppb.New(now.Add(time.Minute)),
						OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
						RequestId:     "req-2",
						WorkflowId:    "wf-2",
					},
				},
			},
			Backfillers: map[string]*schedulerpb.BackfillerState{
				"bf-1": {
					BackfillId: "bf-1",
					Request: &schedulerpb.BackfillerState_BackfillRequest{
						BackfillRequest: &schedulepb.BackfillRequest{
							StartTime:     timestamppb.New(now.Add(-time.Hour)),
							EndTime:       timestamppb.New(now),
							OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
						},
					},
				},
			},
			LastCompletionResult: &schedulerpb.LastCompletionResult{
				Success: &commonpb.Payload{Data: []byte("result-data")},
			},
			SearchAttributes: map[string]*commonpb.Payload{
				"CustomAttr": {Data: []byte("attr-value")},
			},
			Memo: map[string]*commonpb.Payload{
				"MemoKey": {Data: []byte("memo-value")},
			},
		},
	}

	setupMigratedSchedulerForTest(t, req, func(sched *scheduler.Scheduler, ctx chasm.MutableContext) {
		require.Equal(t, namespace, sched.Namespace)
		require.Equal(t, namespaceID, sched.NamespaceId)
		require.Equal(t, scheduleID, sched.ScheduleId)
		require.Equal(t, int64(42), sched.ConflictToken)
		require.False(t, sched.Closed)

		generator := sched.Generator.Get(ctx)
		require.Equal(t, now, generator.LastProcessedTime.AsTime())

		invoker := sched.Invoker.Get(ctx)
		require.Len(t, invoker.BufferedStarts, 2)
		require.Equal(t, "req-1", invoker.BufferedStarts[0].RequestId)
		require.Equal(t, "req-2", invoker.BufferedStarts[1].RequestId)

		require.Len(t, sched.Backfillers, 1)
		bf := sched.Backfillers["bf-1"].Get(ctx)
		require.Equal(t, "bf-1", bf.BackfillId)

		lastResult := sched.LastCompletionResult.Get(ctx)
		require.Equal(t, []byte("result-data"), lastResult.Success.Data)

		events := sched.EventLog.Get(ctx).Events
		require.Len(t, events, 1)
		require.Equal(t, "created via migration from V1", events[0].Message)
		require.NotNil(t, events[0].Time)
	})
}

func TestCreateSchedulerFromMigrationNormalizesNamespaceName(t *testing.T) {
	for _, tc := range []struct {
		name  string
		value string
	}{
		{name: "stale name", value: "previous-name"},
		{name: "missing name"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setupMigratedSchedulerForTest(t, &schedulerpb.CreateFromMigrationStateRequest{
				NamespaceId: namespaceID,
				State: &schedulerpb.SchedulerMigrationState{
					SchedulerState: &schedulerpb.SchedulerState{
						Schedule:    defaultSchedule(),
						Info:        &schedulepb.ScheduleInfo{},
						Namespace:   tc.value,
						NamespaceId: namespaceID,
						ScheduleId:  scheduleID,
					},
					GeneratorState: &schedulerpb.GeneratorState{},
					InvokerState:   &schedulerpb.InvokerState{},
				},
			}, func(sched *scheduler.Scheduler, _ chasm.MutableContext) {
				require.Equal(t, namespace, sched.Namespace)
			})
		})
	}
}

func TestUpdate_WithMemo(t *testing.T) {
	sched, ctx, _ := setupSchedulerForTest(t)
	memoValue := &commonpb.Payload{Data: []byte("test-value")}

	_, err := sched.Update(ctx, &schedulerpb.UpdateScheduleRequest{
		NamespaceId: namespaceID,
		FrontendRequest: &workflowservice.UpdateScheduleRequest{
			Namespace:  namespace,
			ScheduleId: scheduleID,
			Schedule:   defaultSchedule(),
			Memo: &commonpb.Memo{
				Fields: map[string]*commonpb.Payload{"key1": memoValue},
			},
		},
	})
	require.NoError(t, err)

	visibility := sched.Visibility.Get(ctx)
	memo := visibility.CustomMemo(ctx)
	protorequire.ProtoEqual(t, memoValue, memo["key1"])
}

func TestUpdate_WithNilMemo(t *testing.T) {
	sched, ctx, env := setupSchedulerForTest(t)

	visibility := sched.Visibility.Get(ctx)
	visibility.MergeCustomMemo(ctx, map[string]*commonpb.Payload{
		"existing": {Data: []byte("value")},
	})
	err := env.CloseTransaction()
	require.NoError(t, err)

	ctx = env.MutableContext()
	_, err = sched.Update(ctx, &schedulerpb.UpdateScheduleRequest{
		NamespaceId: namespaceID,
		FrontendRequest: &workflowservice.UpdateScheduleRequest{
			Namespace:  namespace,
			ScheduleId: scheduleID,
			Schedule:   defaultSchedule(),
		},
	})
	require.NoError(t, err)

	visibility = sched.Visibility.Get(ctx)
	memo := visibility.CustomMemo(ctx)
	protorequire.ProtoEqual(t, &commonpb.Payload{Data: []byte("value")}, memo["existing"])
}

func TestUpdate_MemoReplaceSemantics(t *testing.T) {
	sched, ctx, env := setupSchedulerForTest(t)

	visibility := sched.Visibility.Get(ctx)
	visibility.MergeCustomMemo(ctx, map[string]*commonpb.Payload{
		"A": {Data: []byte("1")},
		"B": {Data: []byte("2")},
	})
	err := env.CloseTransaction()
	require.NoError(t, err)

	ctx = env.MutableContext()
	_, err = sched.Update(ctx, &schedulerpb.UpdateScheduleRequest{
		NamespaceId: namespaceID,
		FrontendRequest: &workflowservice.UpdateScheduleRequest{
			Namespace:  namespace,
			ScheduleId: scheduleID,
			Schedule:   defaultSchedule(),
			Memo: &commonpb.Memo{
				Fields: map[string]*commonpb.Payload{
					"C": {Data: []byte("3")},
				},
			},
		},
	})
	require.NoError(t, err)

	visibility = sched.Visibility.Get(ctx)
	memo := visibility.CustomMemo(ctx)
	require.Nil(t, memo["A"], "A should be gone after replace")
	require.Nil(t, memo["B"], "B should be gone after replace")
	protorequire.ProtoEqual(t, &commonpb.Payload{Data: []byte("3")}, memo["C"])

	err = env.CloseTransaction()
	require.NoError(t, err)
	ctx = env.MutableContext()
	_, err = sched.Update(ctx, &schedulerpb.UpdateScheduleRequest{
		NamespaceId: namespaceID,
		FrontendRequest: &workflowservice.UpdateScheduleRequest{
			Namespace:  namespace,
			ScheduleId: scheduleID,
			Schedule:   defaultSchedule(),
			Memo: &commonpb.Memo{
				Fields: map[string]*commonpb.Payload{},
			},
		},
	})
	require.NoError(t, err)

	visibility = sched.Visibility.Get(ctx)
	memo = visibility.CustomMemo(ctx)
	require.Empty(t, memo, "memo should be empty after replace with empty map")
}

func TestCreateSchedulerFromMigration_EmptyState(t *testing.T) {
	req := &schedulerpb.CreateFromMigrationStateRequest{
		NamespaceId: namespaceID,
		State: &schedulerpb.SchedulerMigrationState{
			SchedulerState: &schedulerpb.SchedulerState{
				Schedule:      defaultSchedule(),
				Info:          &schedulepb.ScheduleInfo{},
				Namespace:     namespace,
				NamespaceId:   namespaceID,
				ScheduleId:    scheduleID,
				ConflictToken: 1,
			},
			GeneratorState: &schedulerpb.GeneratorState{},
			InvokerState:   &schedulerpb.InvokerState{},
		},
	}

	setupMigratedSchedulerForTest(t, req, func(sched *scheduler.Scheduler, ctx chasm.MutableContext) {
		require.Equal(t, int64(1), sched.ConflictToken)
		require.Empty(t, sched.Backfillers)

		invoker := sched.Invoker.Get(ctx)
		require.Empty(t, invoker.BufferedStarts)
	})
}

func TestCreateSchedulerFromMigration_NoRunning(t *testing.T) {
	ctrl := gomock.NewController(t)
	specProcessor := newRealSpecProcessor(ctrl, testlogger.NewTestLogger(t, testlogger.FailOnExpectedErrorOnly))

	req := &schedulerpb.CreateFromMigrationStateRequest{
		NamespaceId: namespaceID,
		State: &schedulerpb.SchedulerMigrationState{
			SchedulerState: &schedulerpb.SchedulerState{
				Schedule:      defaultSchedule(),
				Info:          &schedulepb.ScheduleInfo{},
				Namespace:     namespace,
				NamespaceId:   namespaceID,
				ScheduleId:    scheduleID,
				ConflictToken: 1,
			},
			GeneratorState: &schedulerpb.GeneratorState{
				LastProcessedTime: timestamppb.New(time.Now().Add(-time.Hour)),
			},
			InvokerState: &schedulerpb.InvokerState{},
		},
	}

	_, _, env := setupExecutionForTest(t, specProcessor, func(ctx chasm.MutableContext) (*scheduler.Scheduler, error) {
		return scheduler.CreateSchedulerFromMigration(ctx, req)
	})

	hasGeneratorTask := false
outer:
	for _, taskList := range env.NodeBackend.TasksByCategory {
		for _, task := range taskList {
			chasmTask, ok := task.(*tasks.ChasmTask)
			if ok && chasmTask.GetVisibilityTime().Equal(chasm.TaskScheduledTimeImmediate) {
				hasGeneratorTask = true
				break outer
			}
		}
	}
	require.True(t, hasGeneratorTask,
		"expected an immediate GeneratorTask after migration with no running workflows")
}

func TestContextMetadata(t *testing.T) {
	t.Run("returns workflow type and task queue", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)
		sched.Schedule.Action = &schedulepb.ScheduleAction{
			Action: &schedulepb.ScheduleAction_StartWorkflow{
				StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
					WorkflowType: &commonpb.WorkflowType{Name: "my-workflow"},
					TaskQueue:    &taskqueuepb.TaskQueue{Name: "my-task-queue"},
				},
			},
		}

		md := sched.ContextMetadata(ctx)
		require.Equal(t, map[string]string{
			"workflow-type":       "my-workflow",
			"workflow-task-queue": "my-task-queue",
		}, md)
	})

	t.Run("returns only workflow type when task queue is empty", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)
		// defaultSchedule sets WorkflowType but no TaskQueue
		md := sched.ContextMetadata(ctx)
		require.Equal(t, map[string]string{
			"workflow-type": "scheduled-wf-type",
		}, md)
	})

	t.Run("returns nil when action is empty", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)
		sched.Schedule.Action = nil

		md := sched.ContextMetadata(ctx)
		require.Nil(t, md)
	})
}

func TestSearchAttributes_NextActionTime(t *testing.T) {

	t.Run("open with future actions emits NextActionTime", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)

		nextAction := time.Now().Add(15 * time.Minute).UTC().Truncate(time.Second)
		later := nextAction.Add(time.Hour)
		generator := sched.Generator.Get(ctx)
		generator.FutureActionTimes = []*timestamppb.Timestamp{
			timestamppb.New(nextAction),
			timestamppb.New(later),
		}

		sas := sched.SearchAttributes(ctx)
		val, ok := findSearchAttribute(t, sas, scheduler.ScheduleNextActionTimeName)
		require.True(t, ok, "expected %s to be present", scheduler.ScheduleNextActionTimeName)
		require.True(t, nextAction.Equal(val.(time.Time)), "want %v, got %v", nextAction, val)
	})

	t.Run("open with no future actions does not emit", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)

		generator := sched.Generator.Get(ctx)
		generator.FutureActionTimes = nil

		sas := sched.SearchAttributes(ctx)
		_, hasNext := findSearchAttribute(t, sas, scheduler.ScheduleNextActionTimeName)
		require.False(t, hasNext, "expected %s to be absent when there is no upcoming action", scheduler.ScheduleNextActionTimeName)
	})

	t.Run("closed does not emit NextActionTime", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)

		sched.Closed = true
		// Future action times left over from before close must not leak through.
		generator := sched.Generator.Get(ctx)
		generator.FutureActionTimes = []*timestamppb.Timestamp{timestamppb.New(time.Now().Add(time.Hour))}

		sas := sched.SearchAttributes(ctx)
		_, hasNext := findSearchAttribute(t, sas, scheduler.ScheduleNextActionTimeName)
		require.False(t, hasNext, "expected %s to be absent once closed", scheduler.ScheduleNextActionTimeName)
	})

	t.Run("sentinel does not emit", func(t *testing.T) {
		sentinel, ctx, _ := setupSentinelForTest(t)

		sas := sentinel.SearchAttributes(ctx)
		_, hasNext := findSearchAttribute(t, sas, scheduler.ScheduleNextActionTimeName)
		require.False(t, hasNext)
	})
}

func TestSearchAttributes_IdleCloseTime(t *testing.T) {

	t.Run("idle schedule emits IdleCloseTime", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)

		closeTime := time.Now().Add(7 * 24 * time.Hour).UTC().Truncate(time.Second)
		sched.IdleCloseTime = timestamppb.New(closeTime)

		sas := sched.SearchAttributes(ctx)
		val, ok := findSearchAttribute(t, sas, scheduler.ScheduleIdleCloseTimeName)
		require.True(t, ok, "expected %s to be present", scheduler.ScheduleIdleCloseTimeName)
		require.True(t, closeTime.Equal(val.(time.Time)), "want %v, got %v", closeTime, val)
	})

	t.Run("schedule with no idle deadline does not emit", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)

		sched.IdleCloseTime = nil

		sas := sched.SearchAttributes(ctx)
		_, has := findSearchAttribute(t, sas, scheduler.ScheduleIdleCloseTimeName)
		require.False(t, has, "expected %s to be absent when not idle", scheduler.ScheduleIdleCloseTimeName)
	})

	t.Run("closed does not emit IdleCloseTime", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)

		sched.Closed = true
		// A deadline left over from before close must not leak through.
		sched.IdleCloseTime = timestamppb.New(time.Now().Add(7 * 24 * time.Hour))

		sas := sched.SearchAttributes(ctx)
		_, has := findSearchAttribute(t, sas, scheduler.ScheduleIdleCloseTimeName)
		require.False(t, has, "expected %s to be absent once closed", scheduler.ScheduleIdleCloseTimeName)
	})

	t.Run("sentinel does not emit", func(t *testing.T) {
		sentinel, ctx, _ := setupSentinelForTest(t)

		sas := sentinel.SearchAttributes(ctx)
		_, has := findSearchAttribute(t, sas, scheduler.ScheduleIdleCloseTimeName)
		require.False(t, has)
	})
}

func TestSearchAttributes_RunningWorkflowCount(t *testing.T) {

	t.Run("counts only started, not-yet-completed workflows", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)

		invoker := sched.Invoker.Get(ctx)
		invoker.BufferedStarts = []*schedulespb.BufferedStart{
			{RequestId: "waiting-1"},
			{RequestId: "running-1", RunId: "run-1"},
			{RequestId: "running-2", RunId: "run-2"},
			{RequestId: "done-1", RunId: "run-3", Completed: &schedulespb.CompletedResult{
				Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			}},
		}

		sas := sched.SearchAttributes(ctx)
		val, ok := findSearchAttribute(t, sas, scheduler.ScheduleRunningWorkflowCountName)
		require.True(t, ok, "expected %s to be present", scheduler.ScheduleRunningWorkflowCountName)
		require.Equal(t, int64(2), val)
	})

	t.Run("emits zero when there are no running workflows", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)
		sched.Invoker.Get(ctx).BufferedStarts = nil

		sas := sched.SearchAttributes(ctx)
		val, ok := findSearchAttribute(t, sas, scheduler.ScheduleRunningWorkflowCountName)
		require.True(t, ok, "expected %s to be present even when zero", scheduler.ScheduleRunningWorkflowCountName)
		require.Equal(t, int64(0), val)
	})

	t.Run("closed does not emit", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)

		sched.Closed = true
		sched.Invoker.Get(ctx).BufferedStarts = []*schedulespb.BufferedStart{
			{RequestId: "running-1", RunId: "run-1"},
		}

		sas := sched.SearchAttributes(ctx)
		_, ok := findSearchAttribute(t, sas, scheduler.ScheduleRunningWorkflowCountName)
		require.False(t, ok, "expected %s to be absent once closed", scheduler.ScheduleRunningWorkflowCountName)
	})

	t.Run("sentinel does not emit", func(t *testing.T) {
		sentinel, ctx, _ := setupSentinelForTest(t)

		sas := sentinel.SearchAttributes(ctx)
		_, ok := findSearchAttribute(t, sas, scheduler.ScheduleRunningWorkflowCountName)
		require.False(t, ok)
	})
}

func TestSearchAttributes_BufferedStartsCount(t *testing.T) {

	t.Run("counts only the not-yet-started backlog", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)

		invoker := sched.Invoker.Get(ctx)
		invoker.BufferedStarts = []*schedulespb.BufferedStart{
			{RequestId: "waiting-1"},
			{RequestId: "waiting-2"},
			{RequestId: "running-1", RunId: "run-1"},
			{RequestId: "done-1", RunId: "run-2", Completed: &schedulespb.CompletedResult{
				Status: enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED,
			}},
		}

		sas := sched.SearchAttributes(ctx)
		val, ok := findSearchAttribute(t, sas, scheduler.ScheduleBufferedStartsCountName)
		require.True(t, ok, "expected %s to be present", scheduler.ScheduleBufferedStartsCountName)
		require.Equal(t, int64(2), val)
	})

	t.Run("emits zero when nothing is buffered", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)
		sched.Invoker.Get(ctx).BufferedStarts = []*schedulespb.BufferedStart{
			{RequestId: "running-1", RunId: "run-1"},
		}

		sas := sched.SearchAttributes(ctx)
		val, ok := findSearchAttribute(t, sas, scheduler.ScheduleBufferedStartsCountName)
		require.True(t, ok, "expected %s to be present even when zero", scheduler.ScheduleBufferedStartsCountName)
		require.Equal(t, int64(0), val)
	})

	t.Run("closed does not emit", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)

		sched.Closed = true
		sched.Invoker.Get(ctx).BufferedStarts = []*schedulespb.BufferedStart{
			{RequestId: "waiting-1"},
		}

		sas := sched.SearchAttributes(ctx)
		_, ok := findSearchAttribute(t, sas, scheduler.ScheduleBufferedStartsCountName)
		require.False(t, ok, "expected %s to be absent once closed", scheduler.ScheduleBufferedStartsCountName)
	})

	t.Run("sentinel does not emit", func(t *testing.T) {
		sentinel, ctx, _ := setupSentinelForTest(t)

		sas := sentinel.SearchAttributes(ctx)
		_, ok := findSearchAttribute(t, sas, scheduler.ScheduleBufferedStartsCountName)
		require.False(t, ok)
	})
}

// Terminating must flip ExecutionStatus so the schedule leaves the CHASM ListSchedules query.
func TestTerminate(t *testing.T) {
	t.Run("closes the schedule and flips ExecutionStatus to Completed", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)

		require.False(t, sched.Closed)
		require.Equal(t, chasm.LifecycleStateRunning, sched.LifecycleState(ctx))
		status, ok := findSearchAttribute(t, sched.SearchAttributes(ctx), sadefs.ExecutionStatus)
		require.True(t, ok)
		require.Equal(t, scheduler.ExecutionStatusRunning, status)

		_, err := sched.Terminate(ctx, chasm.TerminateComponentRequest{})
		require.NoError(t, err)

		require.True(t, sched.Closed)
		require.Equal(t, chasm.LifecycleStateCompleted, sched.LifecycleState(ctx))
		status, ok = findSearchAttribute(t, sched.SearchAttributes(ctx), sadefs.ExecutionStatus)
		require.True(t, ok)
		require.Equal(t, scheduler.ExecutionStatusCompleted, status)
	})

	t.Run("returns ErrClosed when already closed", func(t *testing.T) {
		sched, ctx, _ := setupSchedulerForTest(t)

		_, err := sched.Terminate(ctx, chasm.TerminateComponentRequest{})
		require.NoError(t, err)

		_, err = sched.Terminate(ctx, chasm.TerminateComponentRequest{})
		require.ErrorIs(t, err, scheduler.ErrClosed)
	})

	t.Run("closing after terminate enqueues a visibility task", func(t *testing.T) {
		env := newTestEnv(t)
		sched := env.Scheduler

		_, err := sched.Terminate(env.MutableContext(), chasm.TerminateComponentRequest{})
		require.NoError(t, err)

		// Discard setup tasks; assert only on what closing emits.
		env.NodeBackend.TasksByCategory = nil
		require.NoError(t, env.Node.SetRootComponent(sched))
		require.NoError(t, env.CloseTransaction())

		require.NotEmpty(t, env.NodeBackend.TasksByCategory[tasks.CategoryVisibility],
			"terminate must enqueue a visibility task so the closed status reaches ListSchedules")
	})
}

func findSearchAttribute(t *testing.T, sas []chasm.SearchAttributeKeyValue, alias string) (any, bool) {
	t.Helper()
	for _, sa := range sas {
		if sa.Alias == alias {
			return sa.Value.Value(), true
		}
	}
	return nil, false
}

// Runs the production visibility snapshot path, which errors or panics on an unregistered or mistyped attribute.
func TestSearchAttributes_RoundTripThroughCloseTransaction(t *testing.T) {
	// An expired spec makes the generator set IdleCloseTime and arm its idle task.
	env := newTestEnv(t, withSchedule(expiredSchedule(time.Now())))
	sched := env.Scheduler
	require.NotNil(t, sched.IdleCloseTime)

	ctx := env.MutableContext()
	nextAction := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	generator := sched.Generator.Get(ctx)
	generator.FutureActionTimes = []*timestamppb.Timestamp{timestamppb.New(nextAction)}

	require.NoError(t, env.Node.SetRootComponent(sched))
	err := env.CloseTransaction()
	require.NoError(t, err, "CloseTransaction should accept the scheduler search attributes")
}

// DescribeSchedule's response is marshalled after the read lease is released, so aliased Visibility maps would race
// concurrent writers. Tests the deterministic invariant (independent copies) instead of racing the panic.
func TestScheduler_Describe_ReturnsIsolatedVisibilityMaps(t *testing.T) {
	sched, ctx, _ := setupSchedulerForTest(t)
	specBuilder := newLegacySpecBuilder(0, 0)

	vis := sched.Visibility.Get(ctx)
	vis.MergeCustomMemo(ctx, map[string]*commonpb.Payload{"memoKey": payload.EncodeString("v")})
	require.NoError(t, vis.MergeCustomSearchAttributes(ctx, map[string]*commonpb.Payload{"saKey": payload.EncodeString("v")}))

	resp, err := sched.Describe(ctx, &schedulerpb.DescribeScheduleRequest{
		NamespaceId: namespaceID,
		FrontendRequest: &workflowservice.DescribeScheduleRequest{
			Namespace:  namespace,
			ScheduleId: scheduleID,
		},
	}, specBuilder)
	require.NoError(t, err)

	fr := resp.GetFrontendResponse()
	require.Contains(t, fr.GetMemo().GetFields(), "memoKey")
	require.Contains(t, fr.GetSearchAttributes().GetIndexedFields(), "saKey")

	fr.GetMemo().GetFields()["injectedMemo"] = payload.EncodeString("x")
	fr.GetSearchAttributes().GetIndexedFields()["injectedSA"] = payload.EncodeString("x")

	require.NotContains(t, vis.CustomMemo(ctx), "injectedMemo",
		"DescribeSchedule response Memo must be a copy, not the live Visibility map")
	require.NotContains(t, vis.CustomSearchAttributes(ctx), "injectedSA",
		"DescribeSchedule response SearchAttributes must be a copy, not the live Visibility map")
}

func TestScheduler_Describe_ReturnsTimeSkippingInfo(t *testing.T) {
	sched, ctx, _ := setupSchedulerForTest(t)
	want := &commonpb.TimeSkippingInfo{
		CurrentTime:             timestamppb.New(time.Now().UTC()),
		EffectiveConfig:         &commonpb.TimeSkippingConfig{Enabled: true},
		CurrentSessionSkipCount: 3,
	}

	resp, err := sched.Describe(
		contextWithTimeSkippingInfo{Context: ctx, info: want},
		&schedulerpb.DescribeScheduleRequest{},
		newLegacySpecBuilder(0, 0),
	)
	require.NoError(t, err)
	protorequire.ProtoEqual(t, want, resp.GetFrontendResponse().GetInfo().GetTimeSkippingInfo())
}

func TestScheduler_Describe_DoesNotMutateCachedComponent(t *testing.T) {
	sched, ctx, _ := setupSchedulerForTest(t)
	specBuilder := newLegacySpecBuilder(0, 0)

	sched.Schedule.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED
	sched.Schedule.Policies.CatchupWindow = nil
	generator := sched.Generator.Get(ctx)
	generator.FutureActionTimes = nil

	resp, err := sched.Describe(ctx, &schedulerpb.DescribeScheduleRequest{
		NamespaceId: namespaceID,
		FrontendRequest: &workflowservice.DescribeScheduleRequest{
			Namespace:  namespace,
			ScheduleId: scheduleID,
		},
	}, specBuilder)
	require.NoError(t, err)

	fr := resp.GetFrontendResponse()
	require.Equal(t, enumspb.SCHEDULE_OVERLAP_POLICY_SKIP, fr.GetSchedule().GetPolicies().GetOverlapPolicy())
	require.Equal(t, 365*24*time.Hour, fr.GetSchedule().GetPolicies().GetCatchupWindow().AsDuration())
	require.NotEmpty(t, fr.GetInfo().GetFutureActionTimes(), "Describe should compute future action times on-demand")

	require.Equal(t, enumspb.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED, sched.Schedule.GetPolicies().GetOverlapPolicy(),
		"Describe must not write the default overlap policy back onto the cached component")
	require.Nil(t, sched.Schedule.GetPolicies().GetCatchupWindow(),
		"Describe must not write the default catch-up window back onto the cached component")
	require.Nil(t, generator.GetFutureActionTimes(),
		"Describe must not store computed FutureActionTimes back onto the Generator")
}

func TestScheduler_Describe_ResolvesCatchupWindowFromTweakables(t *testing.T) {
	tweakables := scheduler.DefaultTweakables
	tweakables.DefaultCatchupWindow = 2 * time.Hour
	tweakables.MinCatchupWindow = 5 * time.Minute

	testCases := []struct {
		name     string
		window   *durationpb.Duration
		expected time.Duration
	}{
		{name: "unset", window: nil, expected: tweakables.DefaultCatchupWindow},
		{name: "zero", window: durationpb.New(0), expected: tweakables.DefaultCatchupWindow},
		{name: "negative", window: durationpb.New(-time.Second), expected: tweakables.DefaultCatchupWindow},
		{name: "below minimum", window: durationpb.New(time.Minute), expected: tweakables.MinCatchupWindow},
		{name: "above minimum", window: durationpb.New(time.Hour), expected: time.Hour},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			sched, ctx, _ := setupSchedulerForTest(t)
			sched.Schedule.Policies.CatchupWindow = tc.window
			persistedWindow := sched.Schedule.Policies.CatchupWindow

			resp, err := sched.Describe(
				scheduler.ContextWithTweakables(ctx, tweakables),
				&schedulerpb.DescribeScheduleRequest{},
				newLegacySpecBuilder(0, 0),
			)
			require.NoError(t, err)
			require.Equal(t, tc.expected, resp.GetFrontendResponse().GetSchedule().GetPolicies().GetCatchupWindow().AsDuration())
			require.Same(t, persistedWindow, sched.Schedule.Policies.CatchupWindow)
		})
	}
}

func TestVersions_OptIn(t *testing.T) {
	t.Parallel()
	changed := scheduleForVersions()
	changed.Spec.Jitter = durationpb.New(time.Second)
	paused := scheduleForVersions()
	paused.State.Paused, paused.State.Notes = true, "note"

	tests := []struct {
		name             string
		update           *schedulepb.Schedule
		enableVersioning bool
		expected         []*schedulepb.Schedule
	}{
		{
			name:   "not requested",
			update: changed,
		},
		{
			name:             "requested without a change",
			update:           scheduleForVersions(),
			enableVersioning: true,
			expected:         []*schedulepb.Schedule{scheduleForVersions()},
		},
		{
			name:             "requested with a pause and a note",
			update:           paused,
			enableVersioning: true,
			expected:         []*schedulepb.Schedule{scheduleForVersions()},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := newTestEnv(t, withSchedule(scheduleForVersions()))
			env.updateSchedule(tc.update, tc.enableVersioning)

			env.requireConfigVersions(tc.expected...)
			if !tc.enableVersioning {
				require.Empty(t, env.versionNodeTransitions())
			}
		})
	}
}

func TestVersions_OptInRejectsConfigChange(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)
	req := updateScheduleRequest(scheduleForVersions(), true)
	fields := map[string]*commonpb.Payload{"key": payload.EncodeString("value")}
	req.FrontendRequest.Memo = &commonpb.Memo{Fields: fields}
	req.FrontendRequest.SearchAttributes = &commonpb.SearchAttributes{IndexedFields: fields}
	before := common.CloneProto(env.Scheduler.SchedulerState)

	_, err := env.Scheduler.Update(env.MutableContext(), req)
	require.ErrorIs(t, err, scheduler.ErrMixedVersioningUpdate)
	require.NoError(t, env.CloseTransaction())

	protorequire.ProtoEqual(t, before, env.Scheduler.SchedulerState)
	env.requireConfigVersions()
	visibility := env.Scheduler.Visibility.Get(env.ReadContext())
	require.Empty(t, visibility.CustomMemo(env.ReadContext()))
	require.Empty(t, visibility.CustomSearchAttributes(env.ReadContext()))
}

func TestVersions_OptInWithoutPolicies(t *testing.T) {
	t.Parallel()
	schedule := defaultSchedule()
	schedule.Policies = nil
	env := newTestEnv(t, withSchedule(common.CloneProto(schedule)))
	env.updateSchedule(schedule, true)
	env.requireConfigVersions(schedule)
}

func TestVersions_OptInDatesExistingConfig(t *testing.T) {
	t.Parallel()
	const day = 24 * time.Hour
	tests := []struct {
		name          string
		updateAfter   []time.Duration
		expectedAfter time.Duration
	}{
		{name: "never updated", expectedAfter: 0},
		{name: "updated twice", updateAfter: []time.Duration{day, day}, expectedAfter: 2 * day},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := newTestEnv(t, withSchedule(scheduleForVersions()))
			created := env.TimeSource.Now()
			for _, wait := range tc.updateAfter {
				env.TimeSource.Advance(wait)
				env.updateSchedule(scheduleForVersions(), false)
			}
			env.TimeSource.Advance(day)
			env.updateSchedule(scheduleForVersions(), true)

			protorequire.ProtoSliceEqual(t, []*schedulerpb.ScheduleVersion{
				newestVersion(1, created.Add(tc.expectedAfter)),
			}, storedVersions(env.Scheduler, env.ReadContext()))
		})
	}
}

func TestVersions_OptInAfterMigrationFromV1(t *testing.T) {
	t.Parallel()
	sched, ctx, env := setupMigratedSchedulerForTest(t, &schedulerpb.CreateFromMigrationStateRequest{
		NamespaceId: namespaceID,
		State: &schedulerpb.SchedulerMigrationState{
			SchedulerState: &schedulerpb.SchedulerState{
				Namespace:   namespace,
				NamespaceId: namespaceID,
				ScheduleId:  scheduleID,
				Schedule:    defaultSchedule(),
				Info:        &schedulepb.ScheduleInfo{},
			},
			GeneratorState: &schedulerpb.GeneratorState{},
			InvokerState:   &schedulerpb.InvokerState{},
		},
	}, func(*scheduler.Scheduler, chasm.MutableContext) {})

	_, err := sched.Update(ctx, updateScheduleRequest(defaultSchedule(), true))
	require.NoError(t, err)
	require.NoError(t, env.CloseTransaction())
	env.requireConfigVersions(defaultSchedule())
}

func TestVersions_AddedByConfigChange(t *testing.T) {
	t.Parallel()
	start := func(schedule *schedulepb.Schedule) *workflowpb.NewWorkflowExecutionInfo {
		return schedule.GetAction().GetStartWorkflow()
	}
	fields := map[string]*commonpb.Payload{"key": payload.EncodeString("changed")}

	tests := map[string]func(*schedulepb.Schedule){
		"calendar":       func(s *schedulepb.Schedule) { s.Spec.StructuredCalendar[0].Hour[0].Start = 4 },
		"calendar order": func(s *schedulepb.Schedule) { slices.Reverse(s.Spec.StructuredCalendar) },
		"interval":       func(s *schedulepb.Schedule) { s.Spec.Interval[0].Interval = durationpb.New(time.Hour) },
		"interval phase": func(s *schedulepb.Schedule) { s.Spec.Interval[0].Phase = durationpb.New(time.Second) },
		"exclusion":      func(s *schedulepb.Schedule) { s.Spec.ExcludeStructuredCalendar = nil },
		"start time": func(s *schedulepb.Schedule) {
			s.Spec.StartTime = timestamppb.New(time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC))
		},
		"end time":           func(s *schedulepb.Schedule) { s.Spec.EndTime = nil },
		"empty end time":     func(s *schedulepb.Schedule) { s.Spec.EndTime = &timestamppb.Timestamp{} },
		"jitter":             func(s *schedulepb.Schedule) { s.Spec.Jitter = durationpb.New(time.Second) },
		"time zone":          func(s *schedulepb.Schedule) { s.Spec.TimezoneName = "Europe/Paris" },
		"workflow type":      func(s *schedulepb.Schedule) { start(s).WorkflowType.Name = "changed" },
		"workflow ID":        func(s *schedulepb.Schedule) { start(s).WorkflowId = "changed" },
		"task queue":         func(s *schedulepb.Schedule) { start(s).TaskQueue.Name = "changed" },
		"input":              func(s *schedulepb.Schedule) { start(s).Input = payloads.EncodeString("changed") },
		"execution timeout":  func(s *schedulepb.Schedule) { start(s).WorkflowExecutionTimeout = durationpb.New(time.Hour) },
		"run timeout":        func(s *schedulepb.Schedule) { start(s).WorkflowRunTimeout = durationpb.New(time.Hour) },
		"task timeout":       func(s *schedulepb.Schedule) { start(s).WorkflowTaskTimeout = durationpb.New(time.Second) },
		"retry policy":       func(s *schedulepb.Schedule) { start(s).RetryPolicy.MaximumAttempts = 4 },
		"no retry policy":    func(s *schedulepb.Schedule) { start(s).RetryPolicy = nil },
		"empty retry policy": func(s *schedulepb.Schedule) { start(s).RetryPolicy = &commonpb.RetryPolicy{} },
		"priority":           func(s *schedulepb.Schedule) { start(s).Priority = &commonpb.Priority{PriorityKey: 2} },
		"user metadata":      func(s *schedulepb.Schedule) { start(s).UserMetadata = &sdkpb.UserMetadata{Summary: fields["key"]} },
		"workflow memo":      func(s *schedulepb.Schedule) { start(s).Memo = &commonpb.Memo{Fields: fields} },
		"workflow header":    func(s *schedulepb.Schedule) { start(s).Header = &commonpb.Header{Fields: fields} },
		"workflow search attributes": func(s *schedulepb.Schedule) {
			start(s).SearchAttributes = &commonpb.SearchAttributes{IndexedFields: fields}
		},
		"overlap policy":            func(s *schedulepb.Schedule) { s.Policies.OverlapPolicy = enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL },
		"catchup window":            func(s *schedulepb.Schedule) { s.Policies.CatchupWindow = durationpb.New(time.Hour) },
		"pause on failure":          func(s *schedulepb.Schedule) { s.Policies.PauseOnFailure = true },
		"keep original workflow ID": func(s *schedulepb.Schedule) { s.Policies.KeepOriginalWorkflowId = true },
		"Worker Versioning override": func(s *schedulepb.Schedule) {
			start(s).VersioningOverride = &workflowpb.VersioningOverride{
				Override: &workflowpb.VersioningOverride_AutoUpgrade{AutoUpgrade: true},
			}
		},
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			env := newTestEnv(t, withSchedule(scheduleForVersions()))
			env.updateSchedule(scheduleForVersions(), true)

			changed := scheduleForVersions()
			change(changed)
			env.updateSchedule(changed, false)
			env.updateSchedule(scheduleForVersions(), false)

			env.requireConfigVersions(scheduleForVersions(), changed, scheduleForVersions())
		})
	}
}

func TestVersions_AddedByEmptyValueThatChangesBehavior(t *testing.T) {
	t.Parallel()
	tests := map[string]func(*schedulepb.Schedule){
		"retry policy": func(s *schedulepb.Schedule) {
			s.GetAction().GetStartWorkflow().RetryPolicy = &commonpb.RetryPolicy{}
		},
		"end time": func(s *schedulepb.Schedule) { s.Spec.EndTime = &timestamppb.Timestamp{} },
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			env := newTestEnv(t)
			env.updateSchedule(defaultSchedule(), true)

			changed := defaultSchedule()
			change(changed)
			env.updateSchedule(changed, false)
			env.requireConfigVersions(defaultSchedule(), changed)
		})
	}
}

func TestVersions_NotAddedByOtherRequests(t *testing.T) {
	t.Parallel()
	type request func(*testing.T, *testEnv, chasm.MutableContext) error
	update := func(change func(*schedulerpb.UpdateScheduleRequest)) request {
		return func(_ *testing.T, env *testEnv, ctx chasm.MutableContext) error {
			req := updateScheduleRequest(scheduleForVersions(), false)
			change(req)
			_, err := env.Scheduler.Update(ctx, req)
			return err
		}
	}
	updateConfig := func(change func(*schedulepb.Schedule)) request {
		return update(func(req *schedulerpb.UpdateScheduleRequest) { change(req.GetFrontendRequest().GetSchedule()) })
	}
	patch := func(patch *schedulepb.SchedulePatch) request {
		return func(_ *testing.T, env *testEnv, ctx chasm.MutableContext) error {
			_, err := env.Scheduler.Patch(ctx, &schedulerpb.PatchScheduleRequest{
				NamespaceId: namespaceID,
				FrontendRequest: &workflowservice.PatchScheduleRequest{
					Namespace:  namespace,
					ScheduleId: scheduleID,
					Patch:      patch,
				},
			})
			return err
		}
	}
	fields := map[string]*commonpb.Payload{"key": payload.EncodeString("value")}
	backfillStart := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)

	tests := map[string]request{
		"same config":      update(func(*schedulerpb.UpdateScheduleRequest) {}),
		"opting in again":  update(func(req *schedulerpb.UpdateScheduleRequest) { req.EnableVersioning = true }),
		"pause and note":   updateConfig(func(s *schedulepb.Schedule) { s.State.Paused, s.State.Notes = true, "note" }),
		"limited actions":  updateConfig(func(s *schedulepb.Schedule) { s.State.LimitedActions, s.State.RemainingActions = true, 3 }),
		"calendar comment": updateConfig(func(s *schedulepb.Schedule) { s.Spec.StructuredCalendar[0].Comment = "changed" }),
		"exclusion comment": updateConfig(func(s *schedulepb.Schedule) {
			s.Spec.ExcludeStructuredCalendar[0].Comment = "changed"
		}),
		"workflow ID reuse policy": updateConfig(func(s *schedulepb.Schedule) {
			s.GetAction().GetStartWorkflow().WorkflowIdReusePolicy = enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE
		}),
		"schedule memo": update(func(req *schedulerpb.UpdateScheduleRequest) {
			req.FrontendRequest.Memo = &commonpb.Memo{Fields: fields}
		}),
		"schedule search attributes": update(func(req *schedulerpb.UpdateScheduleRequest) {
			req.FrontendRequest.SearchAttributes = &commonpb.SearchAttributes{IndexedFields: fields}
		}),
		"config from Describe": func(t *testing.T, env *testEnv, ctx chasm.MutableContext) error {
			described, err := env.Scheduler.Describe(env.ReadContext(), &schedulerpb.DescribeScheduleRequest{}, newLegacySpecBuilder(0, 0))
			require.NoError(t, err)
			_, err = env.Scheduler.Update(ctx, updateScheduleRequest(described.GetFrontendResponse().GetSchedule(), false))
			return err
		},
		"pause":   patch(&schedulepb.SchedulePatch{Pause: "note"}),
		"unpause": patch(&schedulepb.SchedulePatch{Unpause: "note"}),
		"trigger": patch(&schedulepb.SchedulePatch{TriggerImmediately: &schedulepb.TriggerImmediatelyRequest{}}),
		"backfill": patch(&schedulepb.SchedulePatch{BackfillRequest: []*schedulepb.BackfillRequest{{
			StartTime: timestamppb.New(backfillStart),
			EndTime:   timestamppb.New(backfillStart.Add(time.Hour)),
		}}}),
	}
	for name, send := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			env := newTestEnv(t, withSchedule(scheduleForVersions()))
			env.updateSchedule(scheduleForVersions(), true)
			before, conflictToken := env.versionNodeTransitions(), env.Scheduler.GetConflictToken()

			require.NoError(t, send(t, env, env.MutableContext()))
			require.NoError(t, env.CloseTransaction())

			env.requireConfigVersions(scheduleForVersions())
			require.Equal(t, before, env.versionNodeTransitions())
			require.Greater(t, env.Scheduler.GetConflictToken(), conflictToken)
		})
	}
}

func TestVersions_NotAddedByEmptyValues(t *testing.T) {
	t.Parallel()
	unset := defaultSchedule()
	unset.Spec.Interval[0].Phase = nil
	unset.GetAction().GetStartWorkflow().RetryPolicy = &commonpb.RetryPolicy{MaximumAttempts: 3}

	empty := common.CloneProto(unset)
	empty.Spec.Interval[0].Phase = &durationpb.Duration{}
	empty.Spec.StartTime = &timestamppb.Timestamp{}
	empty.Spec.Jitter = &durationpb.Duration{}
	start := empty.GetAction().GetStartWorkflow()
	start.Input = &commonpb.Payloads{}
	start.WorkflowExecutionTimeout = &durationpb.Duration{}
	start.WorkflowRunTimeout = &durationpb.Duration{}
	start.WorkflowTaskTimeout = &durationpb.Duration{}
	start.RetryPolicy.InitialInterval = &durationpb.Duration{}
	start.RetryPolicy.MaximumInterval = &durationpb.Duration{}
	start.Memo = &commonpb.Memo{}
	start.SearchAttributes = &commonpb.SearchAttributes{}
	start.Header = &commonpb.Header{}
	start.UserMetadata = &sdkpb.UserMetadata{}
	start.Priority = &commonpb.Priority{}

	env := newTestEnv(t, withSchedule(unset))
	env.updateSchedule(unset, true)
	env.updateSchedule(empty, false)
	env.requireConfigVersions(unset)
}

func TestVersions_NotAddedByOldOverrideFields(t *testing.T) {
	t.Parallel()
	schedule := defaultSchedule()
	schedule.GetAction().GetStartWorkflow().VersioningOverride = &workflowpb.VersioningOverride{
		Override: &workflowpb.VersioningOverride_Pinned{Pinned: &workflowpb.VersioningOverride_PinnedOverride{
			Behavior: workflowpb.VersioningOverride_PINNED_OVERRIDE_BEHAVIOR_PINNED,
			Version:  &deploymentpb.WorkerDeploymentVersion{DeploymentName: "deployment", BuildId: "build"},
		}},
	}
	fromSDK := common.CloneProto(schedule)
	override := fromSDK.GetAction().GetStartWorkflow().GetVersioningOverride()
	override.Behavior = enumspb.VERSIONING_BEHAVIOR_PINNED //nolint:staticcheck // SA1019: SDKs fill the old fields too.
	override.PinnedVersion = "deployment.build"            //nolint:staticcheck // SA1019: SDKs fill the old fields too.

	env := newTestEnv(t, withSchedule(schedule))
	env.updateSchedule(schedule, true)
	env.updateSchedule(fromSDK, false)
	env.requireConfigVersions(schedule)
}

func TestVersions_NotAddedByScheduler(t *testing.T) {
	t.Parallel()
	schedule := scheduleForVersions()
	schedule.Policies.PauseOnFailure = true
	schedule.State.LimitedActions = true
	schedule.State.RemainingActions = 3

	tests := map[string]func(*testing.T, *testEnv){
		"pause after a failed run": func(t *testing.T, env *testEnv) {
			ctx := env.MutableContext()
			env.Scheduler.Invoker.Get(ctx).BufferedStarts = []*schedulespb.BufferedStart{
				{RequestId: "request", WorkflowId: "workflow", RunId: "run", Attempt: 1},
			}
			require.NoError(t, env.Scheduler.HandleNexusCompletion(ctx, &persistencespb.ChasmNexusCompletion{
				RequestId: "request",
				Outcome:   &persistencespb.ChasmNexusCompletion_Failure{Failure: &failurepb.Failure{Message: "failed"}},
				CloseTime: timestamppb.New(env.TimeSource.Now()),
			}))
			require.True(t, env.Scheduler.GetSchedule().GetState().GetPaused())
		},
		"remaining actions counted down": func(t *testing.T, env *testEnv) {
			now := timestamppb.New(env.TimeSource.Now())
			runProcessBufferTestCase(t, env, &processBufferTestCase{
				InitialBufferedStarts: []*schedulespb.BufferedStart{{
					NominalTime: now, ActualTime: now, DesiredTime: now,
					RequestId: "request", OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
				}},
				ExpectedBufferedStarts: 1,
			})
			require.Equal(t, int64(2), env.Scheduler.GetSchedule().GetState().GetRemainingActions())
		},
		"idle close": func(t *testing.T, env *testEnv) {
			require.NoError(t, newIdleHandler(time.Minute).Execute(
				env.MutableContext(), env.Scheduler, chasm.TaskAttributes{}, &schedulerpb.SchedulerIdleTask{}))
			require.True(t, env.Scheduler.GetClosed())
		},
		"migration to V1": func(t *testing.T, env *testEnv) {
			_, err := env.Scheduler.MigrateToWorkflow(env.MutableContext(), &schedulerpb.MigrateToWorkflowRequest{})
			require.NoError(t, err)
		},
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			env := newTestEnv(t, withSchedule(schedule))
			env.updateSchedule(schedule, true)
			before := env.versionNodeTransitions()

			change(t, env)
			require.NoError(t, env.CloseTransaction())

			env.requireConfigVersions(schedule)
			require.Equal(t, before, env.versionNodeTransitions())
		})
	}
}

func TestVersions_NotAddedByRejectedUpdate(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)
	described, err := env.Scheduler.Describe(env.ReadContext(), &schedulerpb.DescribeScheduleRequest{}, newLegacySpecBuilder(0, 0))
	require.NoError(t, err)
	env.updateSchedule(defaultSchedule(), true)

	req := updateScheduleRequest(scheduleForVersions(), false)
	req.FrontendRequest.ConflictToken = described.GetFrontendResponse().GetConflictToken()
	_, err = env.Scheduler.Update(env.MutableContext(), req)
	require.ErrorIs(t, err, scheduler.ErrConflictTokenMismatch)
	require.NoError(t, env.CloseTransaction())
	env.requireConfigVersions(defaultSchedule())
}

func scheduleWithInput(interval time.Duration, inputSize int) *schedulepb.Schedule {
	schedule := defaultSchedule()
	schedule.Spec.Interval[0].Interval = durationpb.New(interval)
	schedule.GetAction().GetStartWorkflow().Input = payloads.EncodeString(strings.Repeat("a", inputSize))
	return schedule
}

func TestVersions_ReadBackAfterManyUpdates(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)
	env.updateSchedule(defaultSchedule(), true)
	var expected []*schedulerpb.ScheduleVersion
	for i := range 120 {
		env.TimeSource.Advance(time.Second)
		schedule := scheduleWithInput(time.Hour+time.Duration(i)*time.Minute, 10)
		env.updateSchedule(schedule, true)
		expected = append(expected, configVersion(int64(i+2), env.TimeSource.Now(), schedule))
	}

	expected[len(expected)-1].Content = nil
	require.Equal(t, int64(121), env.Scheduler.GetCurrentVersion())
	protorequire.ProtoSliceEqual(t, expected[len(expected)-11:], storedVersions(env.Scheduler, env.ReadContext()))
}

func TestVersions_Trim(t *testing.T) {
	t.Parallel()
	const kib = 1024
	tests := []struct {
		name                string
		maxPastVersions     int
		maxPastBytes        int
		inputSizePerVersion []int
		expected            []int64
	}{
		{"under the count", 3, 100 * kib, []int{1, 1, 1}, []int64{1, 2, 3}},
		{"at the count", 3, 100 * kib, []int{1, 1, 1, 1}, []int64{1, 2, 3, 4}},
		{"over the count", 3, 100 * kib, []int{1, 1, 1, 1, 1}, []int64{2, 3, 4, 5}},
		{"over the size", 10, 100 * kib, []int{40 * kib, 40 * kib, 40 * kib, 40 * kib}, []int64{2, 3, 4}},
		{"newest past config over the size", 10, 100 * kib, []int{1, 200 * kib, 1}, []int64{2, 3}},
		{"older config over the size", 10, 100 * kib, []int{1, 200 * kib, 1, 1}, []int64{3, 4}},
		{"limits of zero", 0, 0, []int{1, 1, 1}, []int64{2, 3}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tweakables := scheduler.DefaultTweakables
			tweakables.MaxPastVersions = tc.maxPastVersions
			tweakables.MaxPastVersionsBytes = tc.maxPastBytes

			env := newTestEnv(t, withSchedule(scheduleWithInput(time.Hour, tc.inputSizePerVersion[0])))
			for i, size := range tc.inputSizePerVersion {
				_, err := env.Scheduler.Update(
					scheduler.ContextWithTweakables(env.MutableContext(), tweakables),
					updateScheduleRequest(scheduleWithInput(time.Hour+time.Duration(i)*time.Minute, size), true),
				)
				require.NoError(t, err)
				require.NoError(t, env.CloseTransaction())
			}

			require.Equal(t, tc.expected, versionNumbers(env.Scheduler))
			require.Equal(t, int64(len(tc.inputSizePerVersion)), env.Scheduler.GetCurrentVersion())
		})
	}
}

func TestVersions_TrimAtExactSize(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		spare    int
		expected []int64
	}{
		{"just under the limit", 1, []int64{1, 2, 3}},
		{"at the limit", 0, []int64{1, 2, 3}},
		{"just over the limit", -1, []int64{2, 3}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := newTestEnv(t, withSchedule(scheduleWithInput(time.Hour, 1000)))
			env.updateSchedule(scheduleWithInput(time.Hour, 1000), true)
			versionSize := proto.Size(configVersion(1, env.TimeSource.Now(), scheduleWithInput(time.Hour, 1000)))
			tweakables := scheduler.DefaultTweakables
			tweakables.MaxPastVersionsBytes = 2*versionSize + tc.spare

			for i := range 2 {
				_, err := env.Scheduler.Update(
					scheduler.ContextWithTweakables(env.MutableContext(), tweakables),
					updateScheduleRequest(scheduleWithInput(time.Hour+time.Duration(i+1)*time.Minute, 1000), false),
				)
				require.NoError(t, err)
				require.NoError(t, env.CloseTransaction())
			}
			require.Equal(t, tc.expected, versionNumbers(env.Scheduler))
		})
	}
}

func TestVersions_SuspendThenChangeConfig(t *testing.T) {
	t.Parallel()
	const day = 24 * time.Hour
	first, second, third := scheduleWithInput(time.Hour, 1), scheduleWithInput(time.Hour, 2), scheduleWithInput(time.Hour, 3)
	env := newTestEnv(t, withSchedule(common.CloneProto(first)))
	created := env.TimeSource.Now()
	env.updateSchedule(first, true)

	env.TimeSource.Advance(day)
	env.suspendVersioning()
	require.Equal(t, schedulerpb.VERSIONING_STATE_SUSPENDED, env.Scheduler.GetVersioning())
	require.Equal(t, int64(1), env.Scheduler.GetCurrentVersion())
	env.requireVersions(newestVersion(1, created), suspendMarker(2, created.Add(day)))

	env.TimeSource.Advance(day)
	env.updateSchedule(second, false)
	whileSuspended := []*schedulerpb.ScheduleVersion{configVersion(1, created, first), suspendMarker(2, created.Add(day))}
	env.requireVersions(whileSuspended...)
	transitions := env.versionNodeTransitions()

	env.TimeSource.Advance(day)
	env.updateSchedule(third, false)
	env.requireVersions(whileSuspended...)
	require.Equal(t, transitions, env.versionNodeTransitions())

	env.TimeSource.Advance(day)
	_, err := env.Scheduler.Patch(env.MutableContext(), &schedulerpb.PatchScheduleRequest{
		FrontendRequest: &workflowservice.PatchScheduleRequest{Patch: &schedulepb.SchedulePatch{Pause: "note"}},
	})
	require.NoError(t, err)
	require.NoError(t, env.CloseTransaction())
	env.requireVersions(whileSuspended...)

	env.TimeSource.Advance(day)
	env.turnVersioningOn()
	require.Equal(t, schedulerpb.VERSIONING_STATE_ENABLED, env.Scheduler.GetVersioning())
	require.Equal(t, int64(3), env.Scheduler.GetCurrentVersion())
	env.requireVersions(
		configVersion(1, created, first),
		resumedSuspendMarker(2, created.Add(day), created.Add(5*day)),
		newestVersion(3, created.Add(4*day)),
	)

	env.TimeSource.Advance(day)
	env.updateSchedule(first, false)
	require.Equal(t, int64(4), env.Scheduler.GetCurrentVersion())
	env.requireVersions(
		configVersion(1, created, first),
		resumedSuspendMarker(2, created.Add(day), created.Add(5*day)),
		configVersion(3, created.Add(4*day), third),
		newestVersion(4, created.Add(6*day)),
	)
}

func TestVersions_DroppedByOlderServer(t *testing.T) {
	t.Parallel()
	first, second := scheduleWithInput(time.Hour, 1), scheduleWithInput(time.Hour, 2)
	for _, suspended := range []bool{false, true} {
		t.Run(fmt.Sprintf("suspended=%t", suspended), func(t *testing.T) {
			t.Parallel()
			env := newTestEnv(t, withSchedule(common.CloneProto(first)))
			env.updateSchedule(first, true)
			env.updateSchedule(second, false)
			if suspended {
				env.suspendVersioning()
			}
			clear(env.Scheduler.Versions)

			env.updateSchedule(first, false)
			if suspended {
				env.requireVersions()
				env.turnVersioningOn()
			}
			env.requireVersions(newestVersion(3, env.TimeSource.Now()))
			env.updateSchedule(second, false)
			env.requireVersions(configVersion(3, env.TimeSource.Now(), first), newestVersion(4, env.TimeSource.Now()))
		})
	}
}

func TestVersions_SuspendThenKeepConfig(t *testing.T) {
	t.Parallel()
	first, second, third := scheduleWithInput(time.Hour, 1), scheduleWithInput(time.Hour, 2), scheduleWithInput(time.Hour, 3)
	for _, undone := range []bool{false, true} {
		t.Run(fmt.Sprintf("undone change=%t", undone), func(t *testing.T) {
			t.Parallel()
			env := newTestEnv(t, withSchedule(common.CloneProto(first)))
			created := env.TimeSource.Now()
			env.updateSchedule(first, true)
			env.updateSchedule(second, false)
			env.suspendVersioning()
			beforeResume := env.versionNodeTransitions()
			if undone {
				env.updateSchedule(third, false)
				env.requireVersions(configVersion(1, created, first), configVersion(2, created, second), suspendMarker(3, created))
				env.updateSchedule(second, false)
			}

			env.TimeSource.Advance(time.Hour)
			resumed := env.TimeSource.Now()
			env.turnVersioningOn()
			require.Equal(t, schedulerpb.VERSIONING_STATE_ENABLED, env.Scheduler.GetVersioning())
			require.Equal(t, int64(2), env.Scheduler.GetCurrentVersion())
			env.requireVersions(
				configVersion(1, created, first),
				newestVersion(2, created),
				resumedSuspendMarker(3, created, resumed),
			)
			afterResume := env.versionNodeTransitions()
			require.Equal(t, beforeResume["Versions#1"], afterResume["Versions#1"])
			require.Equal(t, undone, beforeResume["Versions#2"] != afterResume["Versions#2"])

			env.updateSchedule(third, false)
			require.Equal(t, int64(4), env.Scheduler.GetCurrentVersion())
			env.requireVersions(
				configVersion(1, created, first),
				configVersion(2, created, second),
				resumedSuspendMarker(3, created, resumed),
				newestVersion(4, resumed),
			)
		})
	}
}

func TestVersions_SuspendRequest(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name            string
		prepare         func(*testEnv)
		expectedState   schedulerpb.VersioningState
		expectedNumbers []int64
	}{
		{
			name:            "versioning on",
			prepare:         func(env *testEnv) { env.turnVersioningOn() },
			expectedState:   schedulerpb.VERSIONING_STATE_SUSPENDED,
			expectedNumbers: []int64{1, 2},
		},
		{
			name: "already suspended",
			prepare: func(env *testEnv) {
				env.turnVersioningOn()
				env.suspendVersioning()
			},
			expectedState:   schedulerpb.VERSIONING_STATE_SUSPENDED,
			expectedNumbers: []int64{1, 2},
		},
		{
			name:          "never versioned",
			prepare:       func(*testEnv) {},
			expectedState: schedulerpb.VERSIONING_STATE_UNSPECIFIED,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := newTestEnv(t, withSchedule(scheduleForVersions()))
			tc.prepare(env)
			state, versions := common.CloneProto(env.Scheduler.SchedulerState), env.versionNodeTransitions()

			changed := scheduleForVersions()
			changed.Spec.Jitter = durationpb.New(time.Second)
			_, err := env.Scheduler.Update(env.MutableContext(), suspendVersioningRequest(changed))
			require.ErrorIs(t, err, scheduler.ErrMixedVersioningUpdate)
			require.NoError(t, env.CloseTransaction())
			protorequire.ProtoEqual(t, state, env.Scheduler.SchedulerState)
			require.Equal(t, versions, env.versionNodeTransitions())

			paused := scheduleForVersions()
			paused.State.Paused, paused.State.Notes = true, "note"
			_, err = env.Scheduler.Update(env.MutableContext(), suspendVersioningRequest(paused))
			require.NoError(t, err)
			require.NoError(t, env.CloseTransaction())
			require.True(t, env.Scheduler.GetSchedule().GetState().GetPaused())
			require.Equal(t, tc.expectedState, env.Scheduler.GetVersioning())
			require.Equal(t, tc.expectedNumbers, versionNumbers(env.Scheduler))
		})
	}
}

func TestVersions_TurnBackOnRejectsConfigChange(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t, withSchedule(scheduleWithInput(time.Hour, 1)))
	env.turnVersioningOn()
	env.suspendVersioning()
	state, versions := common.CloneProto(env.Scheduler.SchedulerState), env.versionNodeTransitions()

	_, err := env.Scheduler.Update(env.MutableContext(), updateScheduleRequest(scheduleWithInput(time.Hour, 2), true))
	require.ErrorIs(t, err, scheduler.ErrMixedVersioningUpdate)
	require.NoError(t, env.CloseTransaction())
	protorequire.ProtoEqual(t, state, env.Scheduler.SchedulerState)
	require.Equal(t, versions, env.versionNodeTransitions())
}

func TestVersions_MarkerAppliesOnlySizeLimit(t *testing.T) {
	t.Parallel()
	markers := map[string]func(*scheduler.Scheduler, chasm.MutableContext) error{
		"suspend": func(s *scheduler.Scheduler, ctx chasm.MutableContext) error {
			_, err := s.Update(ctx, suspendVersioningRequest(s.GetSchedule()))
			return err
		},
		"delete": func(s *scheduler.Scheduler, ctx chasm.MutableContext) error {
			_, err := s.Delete(ctx, &schedulerpb.DeleteScheduleRequest{})
			return err
		},
	}
	tests := []struct {
		name     string
		spare    int
		expected []int64
	}{
		{"just under the limit", 1, []int64{1, 2, 3, 4}},
		{"at the limit", 0, []int64{1, 2, 3, 4}},
		{"just over the limit", -1, []int64{2, 3, 4}},
	}
	for marker, addMarker := range markers {
		for _, tc := range tests {
			t.Run(marker+" "+tc.name, func(t *testing.T) {
				t.Parallel()
				env := newTestEnv(t, withSchedule(scheduleWithInput(time.Hour, 1000)))
				env.turnVersioningOn()
				versionSize := proto.Size(configVersion(1, env.TimeSource.Now(), scheduleWithInput(time.Hour, 1000)))
				for i := range 2 {
					env.updateSchedule(scheduleWithInput(time.Hour+time.Duration(i+1)*time.Minute, 1000), false)
				}
				tweakables := scheduler.DefaultTweakables
				tweakables.MaxPastVersions = 0
				tweakables.MaxPastVersionsBytes = 2*versionSize + tc.spare

				require.NoError(t, addMarker(env.Scheduler, scheduler.ContextWithTweakables(env.MutableContext(), tweakables)))
				require.NoError(t, env.CloseTransaction())
				require.Equal(t, tc.expected, versionNumbers(env.Scheduler))
			})
		}
	}
}

func TestVersions_TrimAfterSuspend(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name            string
		maxPastVersions int
		changeConfig    bool
		whileSuspended  []int64
		afterResume     []int64
		current         int64
	}{
		{"under the count", 4, true, []int64{1, 2, 3, 4, 5}, []int64{2, 3, 4, 5, 6}, 6},
		{"at the count", 3, true, []int64{2, 3, 4, 5}, []int64{3, 4, 5, 6}, 6},
		{"limit of zero", 0, true, []int64{4, 5}, []int64{4, 6}, 6},
		{"same config at the count", 3, false, []int64{1, 2, 3, 4, 5}, []int64{1, 2, 3, 4, 5}, 4},
		{"same config over the count", 2, false, []int64{2, 3, 4, 5}, []int64{2, 3, 4, 5}, 4},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tweakables := scheduler.DefaultTweakables
			tweakables.MaxPastVersions = tc.maxPastVersions
			env := newTestEnv(t, withSchedule(scheduleWithInput(time.Hour, 1)))
			update := func(req *schedulerpb.UpdateScheduleRequest) {
				_, err := env.Scheduler.Update(scheduler.ContextWithTweakables(env.MutableContext(), tweakables), req)
				require.NoError(t, err)
				require.NoError(t, env.CloseTransaction())
			}
			for i := range 4 {
				update(updateScheduleRequest(scheduleWithInput(time.Hour, i+1), true))
			}
			update(suspendVersioningRequest(env.Scheduler.GetSchedule()))
			if tc.changeConfig {
				update(updateScheduleRequest(scheduleWithInput(time.Hour, 5), false))
			}
			require.Equal(t, tc.whileSuspended, versionNumbers(env.Scheduler))

			update(updateScheduleRequest(env.Scheduler.GetSchedule(), true))
			require.Equal(t, tc.afterResume, versionNumbers(env.Scheduler))
			require.Equal(t, tc.current, env.Scheduler.GetCurrentVersion())
		})
	}
}

func TestVersions_ManySuspendsStayWithinLimits(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t, withSchedule(scheduleWithInput(time.Hour, 1)))
	env.turnVersioningOn()
	for i := range 14 {
		env.updateSchedule(scheduleWithInput(time.Hour, i+2), false)
	}

	var most int
	for range 30 {
		env.suspendVersioning()
		most = max(most, len(env.Scheduler.Versions))
		env.turnVersioningOn()
		most = max(most, len(env.Scheduler.Versions))
	}
	require.Equal(t, 14, most)
	require.Equal(t, int64(15), env.Scheduler.GetCurrentVersion())
	require.Equal(t, []int64{14, 15, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45}, versionNumbers(env.Scheduler))
	protorequire.ProtoEqual(t,
		configVersion(14, env.TimeSource.Now(), scheduleWithInput(time.Hour, 14)),
		env.Scheduler.Versions[14].Get(env.ReadContext()).ScheduleVersion)
}

func TestVersions_LoweredLimitAppliesToNextVersion(t *testing.T) {
	t.Parallel()
	env := newTestEnv(t)
	env.updateSchedule(defaultSchedule(), true)
	for i := range 5 {
		env.updateSchedule(scheduleWithInput(time.Hour+time.Duration(i)*time.Minute, 1), true)
	}
	tweakables := scheduler.DefaultTweakables
	tweakables.MaxPastVersions = 2
	update := func(schedule *schedulepb.Schedule) {
		_, err := env.Scheduler.Update(
			scheduler.ContextWithTweakables(env.MutableContext(), tweakables), updateScheduleRequest(schedule, false))
		require.NoError(t, err)
		require.NoError(t, env.CloseTransaction())
	}
	before := env.versionNodeTransitions()

	update(env.Scheduler.GetSchedule())
	require.Equal(t, before, env.versionNodeTransitions())

	update(scheduleWithInput(24*time.Hour, 1))
	require.Equal(t, []int64{5, 6, 7}, versionNumbers(env.Scheduler))
	require.Equal(t, before["Versions#5"], env.versionNodeTransitions()["Versions#5"])
}
