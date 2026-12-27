package service

import (
	"context"
	"slices"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Cidan/ok/internal/serve/authn"
	searchpb "github.com/Cidan/ok/proto/ok/search/v1"
	okpb "github.com/Cidan/ok/proto/ok/v1"
)

func TestCallers(t *testing.T) {
	want := []okpb.Caller{
		okpb.Caller_CALLER_PEOPLE,
		okpb.Caller_CALLER_ROBOTS,
		okpb.Caller_CALLER_CONTROL,
		okpb.Caller_CALLER_AUTOMATION,
		okpb.Caller_CALLER_WORKER,
		okpb.Caller_CALLER_DEPLOY,
	}
	got := authn.Callers("ok.search.v1.Search")
	if !slices.Equal(got, want) {
		t.Fatalf("ok.search.v1.Search callers = %v, want %v", got, want)
	}
}

func TestAuthorizeReadAndValidation(t *testing.T) {
	srv := New(nil, nil)
	if _, err := srv.SearchCandidates(context.Background(), &searchpb.SearchCandidatesRequest{
		RepositoryId: 1,
		Query:        &searchpb.Query{Pattern: "hello"},
	}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated, got %v", err)
	}

	ctx := authn.NewContext(context.Background(), authn.Caller{
		Principal: "ada.human.example.com",
		ID:        "prn_ada",
	})
	if _, err := srv.SearchCandidates(ctx, &searchpb.SearchCandidatesRequest{
		RepositoryId: 0,
		Query:        &searchpb.Query{Pattern: "hello"},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for missing repo, got %v", err)
	}
	if _, err := srv.SearchCandidates(ctx, &searchpb.SearchCandidatesRequest{
		RepositoryId: 1,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for missing pattern, got %v", err)
	}
}
