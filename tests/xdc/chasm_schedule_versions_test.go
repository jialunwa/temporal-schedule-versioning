package xdc

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	commonpb "go.temporal.io/api/common/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/tests/testcore"
	"go.temporal.io/testx/await"
	"go.temporal.io/testx/protorequire"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type chasmScheduleVersionsSuite struct {
	xdcBaseSuite
}

func TestCHASMScheduleVersionsSuite(t *testing.T) {
	t.Parallel()
	suite.Run(t, new(chasmScheduleVersionsSuite))
}

func (s *chasmScheduleVersionsSuite) SetupSuite() {
	s.enableTransitionHistory = true
	s.dynamicConfigOverrides = map[dynamicconfig.Key]any{
		dynamicconfig.EnableChasm.Key():                          true,
		dynamicconfig.EnableCHASMSchedulerCreation.Key():         true,
		dynamicconfig.CHASMSchedulerCreationRolloutPercent.Key(): 100,
		dynamicconfig.FrontendAllowedExperiments.Key():           []string{"schedule-versioning"},
	}
	s.setupSuite(testcore.WithDCRedirectionPolicy(config.DCRedirectionPolicy{Policy: "all-apis-forwarding"}))
}

func (s *chasmScheduleVersionsSuite) SetupTest() {
	s.setupTest()
}

func (s *chasmScheduleVersionsSuite) TearDownSuite() {
	s.tearDownSuite()
}

func everyHours(sid string, hours int) *schedulepb.Schedule {
	return &schedulepb.Schedule{
		Spec: &schedulepb.ScheduleSpec{Interval: []*schedulepb.IntervalSpec{{
			Interval: durationpb.New(time.Duration(hours) * time.Hour),
		}}},
		Action: &schedulepb.ScheduleAction{Action: &schedulepb.ScheduleAction_StartWorkflow{
			StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
				WorkflowId:   "workflow-" + sid,
				WorkflowType: &commonpb.WorkflowType{Name: "unused"},
				TaskQueue:    &taskqueuepb.TaskQueue{Name: "unused"},
			},
		}},
		State: &schedulepb.ScheduleState{Paused: true},
	}
}

func withVersioning(ctx context.Context, value string) context.Context {
	return metadata.AppendToOutgoingContext(ctx,
		headers.ExperimentHeaderName, "chasm-scheduler",
		headers.ExperimentHeaderName, "schedule-versioning",
		headers.ScheduleVersioningHeaderName, value,
	)
}

func (s *chasmScheduleVersionsSuite) createSchedule(ctx context.Context, cluster int, ns, sid string, hours int) {
	_, err := s.clusters[cluster].FrontendClient().CreateSchedule(ctx, &workflowservice.CreateScheduleRequest{
		Namespace:  ns,
		ScheduleId: sid,
		Schedule:   everyHours(sid, hours),
		RequestId:  uuid.NewString(),
	})
	s.Require().NoError(err)
}

func (s *chasmScheduleVersionsSuite) updateSchedule(ctx context.Context, cluster int, ns, sid string, hours int) {
	_, err := s.clusters[cluster].FrontendClient().UpdateSchedule(ctx, &workflowservice.UpdateScheduleRequest{
		Namespace:  ns,
		ScheduleId: sid,
		Schedule:   everyHours(sid, hours),
		RequestId:  uuid.NewString(),
	})
	s.Require().NoError(err)
}

func (s *chasmScheduleVersionsSuite) scheduleVersions(ctx context.Context, t require.TestingT, cluster int, ns, sid string) []*schedulerpb.ScheduleVersion {
	resp, err := s.clusters[cluster].AdminClient().DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{
		Namespace: ns,
		Execution: &commonpb.WorkflowExecution{WorkflowId: sid},
		Archetype: string(chasm.SchedulerArchetype),
	})
	require.NoError(t, err)
	var versions []*schedulerpb.ScheduleVersion
	for path, node := range resp.GetDatabaseMutableState().GetChasmNodes() {
		if strings.HasPrefix(path, "Versions#") {
			version := &schedulerpb.ScheduleVersion{}
			require.NoError(t, proto.Unmarshal(node.GetData().GetData(), version))
			versions = append(versions, version)
		}
	}
	slices.SortFunc(versions, func(a, b *schedulerpb.ScheduleVersion) int {
		return cmp.Compare(a.GetVersion(), b.GetVersion())
	})
	return versions
}

// requireVersions waits until both clusters hold the same versions, described
// by the hours of each past config, "newest", "suspended" and "deleted".
func (s *chasmScheduleVersionsSuite) requireVersions(ctx context.Context, active int, ns, sid string, expected ...string) {
	versions := s.scheduleVersions(ctx, s.T(), active, ns, sid)
	var got []string
	for i, version := range versions {
		s.Require().Equal(int64(i+1), version.GetVersion())
		switch {
		case version.GetCloseMarker() != nil:
			got = append(got, "deleted")
		case version.GetSuspendMarker() != nil:
			got = append(got, "suspended")
		case version.GetConfig() != nil:
			got = append(got, version.GetConfig().GetSpec().GetInterval()[0].GetInterval().AsDuration().String())
		default:
			got = append(got, "newest")
		}
	}
	s.Require().Equal(expected, got)
	await.Require(ctx, s.T(), func(t *await.T) {
		protorequire.ProtoSliceEqual(t, versions, s.scheduleVersions(t.Context(), t, 1-active, ns, sid))
	}, replicationAwait)
}

func (s *chasmScheduleVersionsSuite) TestVersionsContinueAfterFailover() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createGlobalNamespace()
	const sid = "versions-failover"

	s.createSchedule(withVersioning(ctx, "enable"), 0, ns, sid, 1)
	s.updateSchedule(ctx, 0, ns, sid, 2)
	s.requireVersions(ctx, 0, ns, sid, "1h0m0s", "newest")

	s.updateSchedule(ctx, 1, ns, sid, 3)
	s.requireVersions(ctx, 0, ns, sid, "1h0m0s", "2h0m0s", "newest")

	s.failover(ns, 0, s.clusters[1].ClusterName(), 2)
	s.updateSchedule(ctx, 1, ns, sid, 4)
	s.requireVersions(ctx, 1, ns, sid, "1h0m0s", "2h0m0s", "3h0m0s", "newest")

	_, err := s.clusters[1].FrontendClient().DeleteSchedule(ctx, &workflowservice.DeleteScheduleRequest{Namespace: ns, ScheduleId: sid})
	s.Require().NoError(err)
	s.requireVersions(ctx, 1, ns, sid, "1h0m0s", "2h0m0s", "3h0m0s", "newest", "deleted")

	s.createSchedule(ctx, 1, ns, sid, 5)
	s.requireVersions(ctx, 1, ns, sid, "1h0m0s", "2h0m0s", "3h0m0s", "4h0m0s", "deleted", "newest")
}

func (s *chasmScheduleVersionsSuite) TestOptInThroughStandby() {
	ctx, cancel := context.WithTimeout(s.T().Context(), time.Minute)
	defer cancel()
	ns := s.createGlobalNamespace()
	const sid = "versions-standby-opt-in"

	s.createSchedule(withVersioning(ctx, "enable"), 1, ns, sid, 1)
	s.requireVersions(ctx, 0, ns, sid, "newest")
}

func (s *chasmScheduleVersionsSuite) TestSuspendThroughStandby() {
	ctx, cancel := context.WithTimeout(s.T().Context(), 2*time.Minute)
	defer cancel()
	ns := s.createGlobalNamespace()
	const sid = "versions-standby-suspend"

	s.createSchedule(withVersioning(ctx, "enable"), 0, ns, sid, 1)
	_, err := s.clusters[1].FrontendClient().PatchSchedule(withVersioning(ctx, "suspend"), &workflowservice.PatchScheduleRequest{
		Namespace: ns, ScheduleId: sid, Patch: &schedulepb.SchedulePatch{},
	})
	s.Require().NoError(err)
	s.requireVersions(ctx, 0, ns, sid, "newest", "suspended")

	s.failover(ns, 0, s.clusters[1].ClusterName(), 2)
	s.updateSchedule(ctx, 1, ns, sid, 2)
	s.requireVersions(ctx, 1, ns, sid, "1h0m0s", "suspended")
}
