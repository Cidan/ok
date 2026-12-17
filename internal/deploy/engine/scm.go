package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sort"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	scmpb "github.com/Cidan/ok/proto/ok/scm/v1"
)

// SCM reads main's history from the SCM: Main over its Browse service.
type SCM struct {
	Browse scmpb.BrowseClient
}

// Changed are the files that differ between two commits: both paths of a rename.
func (s SCM) Changed(ctx context.Context, repo int64, from, to []byte) ([]string, error) {
	resp, err := s.Browse.GetCommits(ctx, &scmpb.GetCommitsRequest{RepositoryId: repo, CommitIds: [][]byte{from, to}})
	if err != nil {
		return nil, err
	}
	trees := map[string][]byte{}
	for _, c := range resp.GetCommits() {
		if c.GetConflicted() || len(c.GetRootTree()) != 1 {
			return nil, fmt.Errorf("commit %x has conflicts", c.GetId())
		}
		trees[string(c.GetId())] = c.GetRootTree()[0]
	}
	fromTree, ok1 := trees[string(from)]
	toTree, ok2 := trees[string(to)]
	if !ok1 || !ok2 {
		return nil, fmt.Errorf("the SCM did not return commits %x and %x", from, to)
	}
	if bytes.Equal(fromTree, toTree) {
		return nil, nil
	}
	req := &scmpb.DiffTreesRequest{RepositoryId: repo, FromTree: fromTree, ToTree: toTree, PathsOnly: true}
	set := map[string]bool{}
	add := func(batch []*scmpb.PathChange) {
		for _, ch := range batch {
			set[ch.GetPath()] = true
			if ch.GetOldPath() != "" {
				set[ch.GetOldPath()] = true
			}
		}
	}
	stream, err := s.Browse.StreamDiffTrees(ctx, req)
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			diff, uerr := s.Browse.DiffTrees(ctx, req)
			if uerr != nil {
				return nil, uerr
			}
			add(diff.GetChanges())
		} else {
			return nil, err
		}
	} else {
		first := true
		for {
			diff, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				if first && status.Code(err) == codes.Unimplemented {
					u, uerr := s.Browse.DiffTrees(ctx, req)
					if uerr != nil {
						return nil, uerr
					}
					add(u.GetChanges())
					break
				}
				return nil, err
			}
			first = false
			add(diff.GetChanges())
		}
	}
	out := make([]string, 0, len(set))
	for p := range set {
		out = append(out, p)
	}
	sort.Strings(out)
	return out, nil
}
