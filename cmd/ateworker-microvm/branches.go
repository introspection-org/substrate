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

	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

// A micro-VM cannot be forked, so an actor here has no branches. The calls
// are answered here rather than by the embedded stub, whose status the
// server's interceptor turns into Internal.

// ListWorkloadBranches lists no branches.
func (s *AteWorkerService) ListWorkloadBranches(context.Context, *ateworkerpb.ListWorkloadBranchesRequest) (*ateworkerpb.ListWorkloadBranchesResponse, error) {
	return &ateworkerpb.ListWorkloadBranchesResponse{}, nil
}

// ForkWorkload is not supported.
func (s *AteWorkerService) ForkWorkload(context.Context, *ateworkerpb.ForkWorkloadRequest) (*ateworkerpb.ForkWorkloadResponse, error) {
	return nil, apierror.Unimplemented("a micro-VM actor cannot be forked")
}

// DeleteWorkloadBranch is not supported.
func (s *AteWorkerService) DeleteWorkloadBranch(context.Context, *ateworkerpb.DeleteWorkloadBranchRequest) (*ateworkerpb.DeleteWorkloadBranchResponse, error) {
	return nil, apierror.Unimplemented("a micro-VM actor has no branches")
}
