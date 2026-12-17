package review

import (
	"context"
	"strings"
	"testing"

	"google.golang.org/grpc"

	"github.com/Cidan/ok/internal/authz"
	"github.com/Cidan/ok/internal/control/db"
	automationpb "github.com/Cidan/ok/proto/ok/automation/v1"
	scmpb "github.com/Cidan/ok/proto/ok/scm/v1"
)

type stubAutomation struct{}

func (stubAutomation) GetPre(context.Context, *automationpb.GetPreRequest, ...grpc.CallOption) (*automationpb.Pre, error) {
	return &automationpb.Pre{Verdict: automationpb.Pre_VERDICT_PASSED}, nil
}

func (stubAutomation) StartPre(context.Context, *automationpb.StartPreRequest, ...grpc.CallOption) (*automationpb.Pre, error) {
	return &automationpb.Pre{Verdict: automationpb.Pre_VERDICT_PASSED}, nil
}

func (stubAutomation) Submit(context.Context, *automationpb.SubmitRequest, ...grpc.CallOption) (*automationpb.Submission, error) {
	return &automationpb.Submission{}, nil
}

func (stubAutomation) CancelSubmission(context.Context, *automationpb.CancelSubmissionRequest, ...grpc.CallOption) (*automationpb.Submission, error) {
	return &automationpb.Submission{}, nil
}

func (stubAutomation) ListSubmissions(context.Context, *automationpb.ListSubmissionsRequest, ...grpc.CallOption) (*automationpb.ListSubmissionsResponse, error) {
	return &automationpb.ListSubmissionsResponse{}, nil
}

type stubAccess struct{}

func (stubAccess) Decide(context.Context, string, *authz.Token, int64, authz.Action) (authz.Decision, error) {
	return authz.Decision{Allowed: true}, nil
}

func (stubAccess) Admins(context.Context, int64) ([]string, error) {
	return []string{"alice"}, nil
}

func TestCheckReusesKnownEvaluation(t *testing.T) {
	ctx := context.Background()
	head := []byte{1, 2, 3}
	otherHead := []byte{4, 5, 6}
	svc := &Service{auto: stubAutomation{}, access: stubAccess{}}
	repo := &scmpb.Repository{Id: 1, Name: "r", Head: head}
	cl := func(n int64) db.ChangeList {
		return db.ChangeList{Repo: 1, Number: n, Author: "alice", Status: db.StatusOpen, CurrentPatchset: 1}
	}
	// Empty Patchsets makes Evaluate fail deterministically without contacting scm when invoked.
	scmCL := func(n int64) *scmpb.ChangeList {
		return &scmpb.ChangeList{Number: n, CurrentPatchset: 1}
	}
	single := &landing{items: []db.ChangeList{cl(10)}, scms: []*scmpb.ChangeList{scmCL(10)}}
	satisfied := &Evaluation{Head: head, Status: &Status{LGTMSatisfied: true}}
	unsatisfied := &Evaluation{Head: head, Status: &Status{LGTMSatisfied: false}}

	if err := svc.check(ctx, repo, single, "alice", head, false, satisfied); err != nil {
		t.Fatalf("matching satisfied evaluation: got %v, want nil", err)
	}
	if err := svc.check(ctx, repo, single, "alice", head, false, unsatisfied); err == nil || !IsUserError(err) {
		t.Fatalf("matching unsatisfied evaluation: got %v, want UserError", err)
	}
	if err := svc.check(ctx, repo, single, "alice", head, false, nil); err == nil || !strings.Contains(err.Error(), "no patchset") {
		t.Fatalf("nil evaluation: got %v, want Evaluate error", err)
	}
	if err := svc.check(ctx, repo, single, "alice", head, false, &Evaluation{Head: otherHead, Status: satisfied.Status}); err == nil || !strings.Contains(err.Error(), "no patchset") {
		t.Fatalf("mismatched head evaluation: got %v, want Evaluate error", err)
	}
	stacked := &landing{
		items: []db.ChangeList{cl(9), cl(10)},
		scms:  []*scmpb.ChangeList{scmCL(9), scmCL(10)},
	}
	if err := svc.check(ctx, repo, stacked, "alice", head, false, satisfied); err == nil || !strings.Contains(err.Error(), "CL 9 has no patchset") {
		t.Fatalf("stacked parent must still be evaluated: got %v", err)
	}
}
