//go:build linux

// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"

	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

// The control API lists an actor's branches before every suspend, so a
// micro-VM worker must answer with none rather than an error.
func TestMicroVMHasNoBranches(t *testing.T) {
	s := &AteWorkerService{}
	resp, err := s.ListWorkloadBranches(context.Background(), &ateworkerpb.ListWorkloadBranchesRequest{})
	if err != nil || len(resp.GetBranches()) != 0 {
		t.Errorf("ListWorkloadBranches() = %v, %v; want no branches and no error", resp.GetBranches(), err)
	}
	if _, err := s.ForkWorkload(context.Background(), &ateworkerpb.ForkWorkloadRequest{}); apierror.Code(err) != codes.Unimplemented {
		t.Errorf("ForkWorkload() = %v, want Unimplemented", err)
	}
	if _, err := s.DeleteWorkloadBranch(context.Background(), &ateworkerpb.DeleteWorkloadBranchRequest{}); apierror.Code(err) != codes.Unimplemented {
		t.Errorf("DeleteWorkloadBranch() = %v, want Unimplemented", err)
	}
}
