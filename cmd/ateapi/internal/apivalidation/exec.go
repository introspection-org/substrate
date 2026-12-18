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

package apivalidation

import (
	"context"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
	"k8s.io/apimachinery/pkg/api/operation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func ValidateCreateActorExecRequest(ctx context.Context, gates *preview.Gates, req *ateapi.CreateActorExecRequest) field.ErrorList {
	// Call the generated validation.
	op := MakeCreateOp(ctx, gates)
	return Validate_CreateActorExecRequest(ctx, op, nil, req, nil)
}

func ValidateReadActorExecOutputRequest(ctx context.Context, gates *preview.Gates, req *ateapi.ReadActorExecOutputRequest) field.ErrorList {
	// Call the generated validation.
	op := MakeCreateOp(ctx, gates)
	return Validate_ReadActorExecOutputRequest(ctx, op, nil, req, nil)
}

// ValidateWriteActorExecInputRequest validates one frame of the stream.
func ValidateWriteActorExecInputRequest(ctx context.Context, gates *preview.Gates, req *ateapi.WriteActorExecInputRequest) field.ErrorList {
	// Call the generated validation.
	op := MakeCreateOp(ctx, gates)
	return Validate_WriteActorExecInputRequest(ctx, op, nil, req, nil)
}

func ValidateWaitActorExecRequest(ctx context.Context, gates *preview.Gates, req *ateapi.WaitActorExecRequest) field.ErrorList {
	// Call the generated validation.
	op := MakeCreateOp(ctx, gates)
	return Validate_WaitActorExecRequest(ctx, op, nil, req, nil)
}

func ValidateSignalActorExecRequest(ctx context.Context, gates *preview.Gates, req *ateapi.SignalActorExecRequest) field.ErrorList {
	// Call the generated validation.
	op := MakeCreateOp(ctx, gates)
	return Validate_SignalActorExecRequest(ctx, op, nil, req, nil)
}

// ValidateCustom_ActorExecInputChunk holds a frame to the rule every hop of
// the exec path shares through internal/resources.
func ValidateCustom_ActorExecInputChunk(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ *ateapi.ActorExecInputChunk) field.ErrorList {
	return resources.ValidateExecInputChunk(fldPath, value.GetData(), value.GetEof())
}
