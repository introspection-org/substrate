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

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/cmd/atelet/internal/apivalidation"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/resources"
)

// branchCallError keeps the worker's status for a branch call.
func branchCallError(rpc string, err error) error {
	if status.Code(err) == codes.Unavailable {
		return apierror.Unavailable("worker %s: the worker is unavailable: %s", rpc, status.Convert(err).Message())
	}
	return branchStatusError(err)
}

// branchStatusError turns the status of a branch call into an API error with
// the same code, since the code is the answer: the branch exists, the actor
// has too many, or it cannot fork. Any other code is left to become Internal.
func branchStatusError(err error) error {
	msg := status.Convert(err).Message()
	switch status.Code(err) {
	case codes.AlreadyExists:
		return apierror.AlreadyExists("%s", msg)
	case codes.NotFound:
		return apierror.NotFound("%s", msg)
	case codes.ResourceExhausted:
		return apierror.ResourceExhausted("%s", msg)
	case codes.FailedPrecondition:
		return apierror.FailedPrecondition("%s", msg)
	case codes.InvalidArgument:
		return apierror.InvalidArgument("%s", msg)
	case codes.Unimplemented:
		return apierror.Unimplemented("%s", msg)
	case codes.Unavailable:
		return apierror.Unavailable("%s", msg)
	}
	return err
}

// Fork forks a branch from the main branch of a running actor's sandbox.
func (s *Atelet) Fork(ctx context.Context, req *ateletpb.ForkRequest) (*ateletpb.ForkResponse, error) {
	if errs := apivalidation.ValidateForkRequest(ctx, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	unlockActor, err := s.lockActor(ctx, req.GetActorUid())
	if err != nil {
		return nil, err
	}
	defer unlockActor()

	client, err := s.dialWorker(ctx, req.GetWorkerPodUid())
	if err != nil {
		return nil, err
	}
	if _, err := client.ForkWorkload(ctx, &ateworkerpb.ForkWorkloadRequest{
		ActorUid:     req.GetActorUid(),
		Branch:       req.GetBranch(),
		TtlSeconds:   req.GetTtlSeconds(),
		SourceBranch: req.GetSourceBranch(),
	}); err != nil {
		return nil, branchCallError("ForkWorkload", err)
	}
	return &ateletpb.ForkResponse{}, nil
}

// DeleteBranch destroys a branch that Fork made.
func (s *Atelet) DeleteBranch(ctx context.Context, req *ateletpb.DeleteBranchRequest) (*ateletpb.DeleteBranchResponse, error) {
	if errs := apivalidation.ValidateDeleteBranchRequest(ctx, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	unlockActor, err := s.lockActor(ctx, req.GetActorUid())
	if err != nil {
		return nil, err
	}
	defer unlockActor()

	client, err := s.dialWorker(ctx, req.GetWorkerPodUid())
	if err != nil {
		return nil, err
	}
	if _, err := client.DeleteWorkloadBranch(ctx, &ateworkerpb.DeleteWorkloadBranchRequest{ActorUid: req.GetActorUid(), Branch: req.GetBranch()}); err != nil {
		return nil, branchCallError("DeleteWorkloadBranch", err)
	}
	return &ateletpb.DeleteBranchResponse{}, nil
}

// ExtendBranch starts anew the TTL of a branch that Fork made. It takes no
// actor lock: it changes nothing a suspend or a fork depends on.
func (s *Atelet) ExtendBranch(ctx context.Context, req *ateletpb.ExtendBranchRequest) (*ateletpb.ExtendBranchResponse, error) {
	if errs := apivalidation.ValidateExtendBranchRequest(ctx, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	client, err := s.dialWorker(ctx, req.GetWorkerPodUid())
	if err != nil {
		return nil, err
	}
	if _, err := client.ExtendWorkloadBranch(ctx, &ateworkerpb.ExtendWorkloadBranchRequest{
		ActorUid:   req.GetActorUid(),
		Branch:     req.GetBranch(),
		TtlSeconds: req.GetTtlSeconds(),
	}); err != nil {
		return nil, branchCallError("ExtendWorkloadBranch", err)
	}
	return &ateletpb.ExtendBranchResponse{}, nil
}
