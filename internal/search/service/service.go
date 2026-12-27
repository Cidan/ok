// Package service implements ok.search.v1.Search over the search Engine with caller authentication
// and per-repository read authorization.
package service

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Cidan/ok/internal/authz"
	"github.com/Cidan/ok/internal/search/index"
	"github.com/Cidan/ok/internal/serve/authn"
	searchpb "github.com/Cidan/ok/proto/ok/search/v1"
)

// Server implements searchpb.SearchServer.
type Server struct {
	searchpb.UnimplementedSearchServer
	engine  *index.Engine
	checker *authz.Checker
}

// New constructs a Search gRPC service backed by engine and optional repository authorizer.
func New(engine *index.Engine, checker *authz.Checker) *Server {
	return &Server{engine: engine, checker: checker}
}

func (s *Server) authorizeRead(ctx context.Context, repoID int64) error {
	if repoID <= 0 {
		return status.Error(codes.InvalidArgument, "repository_id is required")
	}
	c, ok := authn.FromContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "unauthenticated caller")
	}
	if c.IsRole() || s.checker == nil {
		return nil
	}
	d, err := s.checker.Decide(ctx, c.ID, c.Token, repoID, authz.ReadCode)
	if err != nil {
		return status.Errorf(codes.Unavailable, "authorizing search on repository %d: %v", repoID, err)
	}
	if !d.Visible {
		return status.Errorf(codes.NotFound, "no repository has the ID %d", repoID)
	}
	if !d.Allowed {
		return status.Errorf(codes.PermissionDenied, "%s", d.Why)
	}
	return nil
}

func (s *Server) SearchMatches(req *searchpb.SearchMatchesRequest, stream searchpb.Search_SearchMatchesServer) error {
	ctx := stream.Context()
	if err := s.authorizeRead(ctx, req.GetRepositoryId()); err != nil {
		return err
	}
	if req.GetQuery() == nil || req.GetQuery().GetPattern() == "" {
		return status.Error(codes.InvalidArgument, "query.pattern is required")
	}
	if n := len(req.GetTreeId()); n != 0 && n != 32 {
		return status.Error(codes.InvalidArgument, "tree_id must be 32 bytes or empty")
	}
	if n := len(req.GetCommitId()); n != 0 && n != 32 {
		return status.Error(codes.InvalidArgument, "commit_id must be 32 bytes or empty")
	}
	err := s.engine.SearchMatches(ctx, req, func(resp *searchpb.SearchMatchesResponse) error {
		return stream.Send(resp)
	})
	return mapErr(err)
}

func (s *Server) SearchCandidates(ctx context.Context, req *searchpb.SearchCandidatesRequest) (*searchpb.SearchCandidatesResponse, error) {
	if err := s.authorizeRead(ctx, req.GetRepositoryId()); err != nil {
		return nil, err
	}
	if req.GetQuery() == nil || req.GetQuery().GetPattern() == "" {
		return nil, status.Error(codes.InvalidArgument, "query.pattern is required")
	}
	if n := len(req.GetTreeId()); n != 0 && n != 32 {
		return nil, status.Error(codes.InvalidArgument, "tree_id must be 32 bytes or empty")
	}
	if n := len(req.GetCommitId()); n != 0 && n != 32 {
		return nil, status.Error(codes.InvalidArgument, "commit_id must be 32 bytes or empty")
	}
	resp, err := s.engine.SearchCandidates(ctx, req)
	if err != nil {
		return nil, mapErr(err)
	}
	return resp, nil
}

func (s *Server) GetIndexStatus(ctx context.Context, req *searchpb.GetIndexStatusRequest) (*searchpb.GetIndexStatusResponse, error) {
	if err := s.authorizeRead(ctx, req.GetRepositoryId()); err != nil {
		return nil, err
	}
	resp, err := s.engine.GetIndexStatus(ctx, req.GetRepositoryId())
	if err != nil {
		return nil, mapErr(err)
	}
	return resp, nil
}

func mapErr(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	if errors.Is(err, context.Canceled) {
		return status.Error(codes.Canceled, err.Error())
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, err.Error())
	}
	return status.Error(codes.Internal, err.Error())
}
