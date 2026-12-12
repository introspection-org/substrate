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

package controlapi

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/apivalidation"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/resources"
)

// runningActorAtelet returns the atelet of the node a RUNNING actor is on,
// with the actor. A branch exists only in a running sandbox, so there is
// nothing to do for an actor in any other state.
func (s *RPCService) runningActorAtelet(ctx context.Context, ref *ateapi.ObjectRef) (ateletpb.AteletClient, *ateapi.Actor, error) {
	if !s.gates.IsEnabledFor(ctx, preview.GateLiveFork) {
		return nil, nil, apierror.FailedPrecondition("branches require the %s preview gate to be enabled on the server and the client to opt in to preview features (kubectl ate --preview, or the %s header)", preview.GateLiveFork, preview.Header)
	}
	actorRef := resources.ActorRefFromObjectRef(ref)
	setSpanActorRefAttributes(ctx, actorRef)

	actor, err := s.impl.GetActor(ctx, actorRef)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil, apierror.NotFound("Actor %s not found", actorRef).WithCause(err)
	} else if err != nil {
		return nil, nil, fmt.Errorf("while retrieving actor: %w", err)
	}
	if state := actor.GetStatus().GetState(); state != ateapi.ActorState_ACTOR_STATE_RUNNING {
		return nil, nil, apierror.FailedPrecondition("Actor %s is %s, and only a RUNNING actor has branches", actorRef, state)
	}
	nodeName := actor.GetStatus().GetWorkerAssignment().GetNodeName()
	conn, err := s.dialer.DialForAteletOnNode(nodeName)
	if err != nil {
		return nil, nil, fmt.Errorf("while getting atelet conn for node %q: %w", nodeName, err)
	}
	return ateletpb.NewAteletClient(conn), actor, nil
}

// refuseSuspendWithBranches fails a suspend of an actor that has branches. A
// suspend keeps an actor's work, and a branch is not in the snapshot: its
// work would be lost by a call that loses nothing else. The caller discards
// the branches first, which makes losing one its own decision.
//
// It looks before the suspend starts because a checkpoint the worker refuses
// crashes the actor. A branch forked after it looked is ended by the worker.
func (s *RPCService) refuseSuspendWithBranches(ctx context.Context, actorRef resources.ActorRef) error {
	if !s.gates.IsEnabled(preview.GateLiveFork) {
		return nil
	}
	actor, err := s.impl.GetActor(ctx, actorRef)
	if err != nil || actor.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_RUNNING {
		// The suspend reports a missing actor, and no other state has branches.
		return nil
	}
	nodeName := actor.GetStatus().GetWorkerAssignment().GetNodeName()
	conn, err := s.dialer.DialForAteletOnNode(nodeName)
	if err != nil {
		return fmt.Errorf("while getting atelet conn for node %q: %w", nodeName, err)
	}
	resp, err := ateletpb.NewAteletClient(conn).ListBranches(ctx, &ateletpb.ListBranchesRequest{
		WorkerPodUid: actor.GetStatus().GetWorkerAssignment().GetWorkerPodUid(),
		ActorUid:     actor.GetMetadata().GetUid(),
	})
	switch status.Code(err) {
	case codes.NotFound, codes.Unimplemented:
		// The worker no longer runs the actor, or is one that cannot fork (a
		// microVM worker, or one from before branches): no branch to lose.
		return nil
	}
	if err != nil {
		return branchStatusError(err)
	}
	if branches := resp.GetBranches(); len(branches) > 0 {
		return apierror.FailedPrecondition("Actor %s has branches (%s) that a suspend would end; discard them first", actorRef, strings.Join(branches, ", "))
	}
	return nil
}

// ForkActor makes a branch of a running actor inside its sandbox.
func (s *RPCService) ForkActor(ctx context.Context, req *ateapi.ForkActorRequest) (*ateapi.ForkActorResponse, error) {
	if errs := apivalidation.ValidateForkActorRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	client, actor, err := s.runningActorAtelet(ctx, req.GetActor())
	if err != nil {
		return nil, err
	}
	if _, err := client.Fork(ctx, &ateletpb.ForkRequest{
		WorkerPodUid: actor.GetStatus().GetWorkerAssignment().GetWorkerPodUid(),
		ActorUid:     actor.GetMetadata().GetUid(),
		Branch:       req.GetBranch(),
		SourceBranch: req.GetSourceBranch(),
	}); err != nil {
		return nil, branchStatusError(err)
	}
	return &ateapi.ForkActorResponse{}, nil
}

// DiscardActorBranch ends a branch that ForkActor made.
func (s *RPCService) DiscardActorBranch(ctx context.Context, req *ateapi.DiscardActorBranchRequest) (*ateapi.DiscardActorBranchResponse, error) {
	if errs := apivalidation.ValidateDiscardActorBranchRequest(ctx, s.gates, req); len(errs) > 0 {
		return nil, resources.ToAPIError(errs)
	}
	client, actor, err := s.runningActorAtelet(ctx, req.GetActor())
	if err != nil {
		return nil, err
	}
	if _, err := client.DeleteBranch(ctx, &ateletpb.DeleteBranchRequest{
		WorkerPodUid: actor.GetStatus().GetWorkerAssignment().GetWorkerPodUid(),
		ActorUid:     actor.GetMetadata().GetUid(),
		Branch:       req.GetBranch(),
	}); err != nil {
		return nil, branchStatusError(err)
	}
	return &ateapi.DiscardActorBranchResponse{}, nil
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
