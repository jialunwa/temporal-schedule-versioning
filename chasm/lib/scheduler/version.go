package scheduler

import (
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/chasm/lib/scheduler/internal"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/worker_versioning"
	"go.temporal.io/server/service/worker/scheduler"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type Version struct {
	chasm.UnimplementedComponent

	*schedulerpb.ScheduleVersion
}

func (v *Version) LifecycleState(ctx chasm.Context) chasm.LifecycleState {
	return chasm.LifecycleStateRunning
}

// readOnlyContext lets a mutation read a component without marking it as changed.
type readOnlyContext struct {
	chasm.Context
}

func fillConfigDefaults(schedule *schedulepb.Schedule, tweakables Tweakables) {
	if schedule.GetPolicies() == nil {
		schedule.Policies = &schedulepb.SchedulePolicies{}
	}
	schedule.Policies.OverlapPolicy = internal.ResolveOverlapPolicy(
		enumspb.SCHEDULE_OVERLAP_POLICY_UNSPECIFIED,
		schedule.GetPolicies().GetOverlapPolicy(),
	)
	schedule.Policies.CatchupWindow = durationpb.New(catchupWindow(schedule, tweakables))
	scheduler.CleanSpec(schedule.GetSpec())
}

func sameConfig(a, b *schedulepb.Schedule, tweakables Tweakables) bool {
	return proto.Equal(comparableConfig(a, tweakables), comparableConfig(b, tweakables))
}

// SDKs send empty values for fields that were never set, so empty counts as unset.
// An empty retry policy and an empty end time stay, because they change behavior.
func comparableConfig(schedule *schedulepb.Schedule, tweakables Tweakables) *schedulepb.Schedule {
	config := common.CloneProto(schedule)
	config.State = nil
	fillConfigDefaults(config, tweakables)

	if spec := config.GetSpec(); spec != nil {
		spec.StartTime = unsetIfEmpty(spec.GetStartTime())
		spec.Jitter = unsetIfEmpty(spec.GetJitter())
		for _, interval := range spec.GetInterval() {
			interval.Phase = unsetIfEmpty(interval.GetPhase())
		}
		for _, calendar := range spec.GetStructuredCalendar() {
			calendar.Comment = ""
		}
		for _, calendar := range spec.GetExcludeStructuredCalendar() {
			calendar.Comment = ""
		}
	}
	if start := config.GetAction().GetStartWorkflow(); start != nil {
		start.WorkflowIdReusePolicy = enumspb.WORKFLOW_ID_REUSE_POLICY_UNSPECIFIED
		start.WorkflowExecutionTimeout = unsetIfEmpty(start.GetWorkflowExecutionTimeout())
		start.WorkflowRunTimeout = unsetIfEmpty(start.GetWorkflowRunTimeout())
		start.WorkflowTaskTimeout = unsetIfEmpty(start.GetWorkflowTaskTimeout())
		start.Input = unsetIfEmpty(start.GetInput())
		start.Memo = unsetIfEmpty(start.GetMemo())
		start.SearchAttributes = unsetIfEmpty(start.GetSearchAttributes())
		start.Header = unsetIfEmpty(start.GetHeader())
		start.UserMetadata = unsetIfEmpty(start.GetUserMetadata())
		start.Priority = unsetIfEmpty(start.GetPriority())
		start.VersioningOverride = worker_versioning.ConvertOverrideToV32(start.GetVersioningOverride())
		if retry := start.GetRetryPolicy(); retry != nil {
			retry.InitialInterval = unsetIfEmpty(retry.GetInitialInterval())
			retry.MaximumInterval = unsetIfEmpty(retry.GetMaximumInterval())
		}
	}
	return config
}

func unsetIfEmpty[T proto.Message](message T) T {
	if proto.Size(message) == 0 {
		var unset T
		return unset
	}
	return message
}
