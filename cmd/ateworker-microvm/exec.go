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

	"google.golang.org/grpc"

	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

// The micro-VM class runs no commands in an actor. Each exec RPC says so with
// an apierror, because the interceptors report any other error as Internal.

func errNoExec() error {
	return apierror.Unimplemented("the microvm sandbox class does not run commands in an actor")
}

// CreateExec implements ateworkerpb.Worker/CreateExec.
func (s *AteWorkerService) CreateExec(context.Context, *ateworkerpb.CreateExecRequest) (*ateworkerpb.CreateExecResponse, error) {
	return nil, errNoExec()
}

// ReadExecOutput implements ateworkerpb.Worker/ReadExecOutput.
func (s *AteWorkerService) ReadExecOutput(*ateworkerpb.ReadExecOutputRequest, grpc.ServerStreamingServer[ateworkerpb.ReadExecOutputResponse]) error {
	return errNoExec()
}

// WriteExecInput implements ateworkerpb.Worker/WriteExecInput.
func (s *AteWorkerService) WriteExecInput(grpc.ClientStreamingServer[ateworkerpb.WriteExecInputRequest, ateworkerpb.WriteExecInputResponse]) error {
	return errNoExec()
}

// WaitExec implements ateworkerpb.Worker/WaitExec.
func (s *AteWorkerService) WaitExec(context.Context, *ateworkerpb.WaitExecRequest) (*ateworkerpb.WaitExecResponse, error) {
	return nil, errNoExec()
}

// SignalExec implements ateworkerpb.Worker/SignalExec.
func (s *AteWorkerService) SignalExec(context.Context, *ateworkerpb.SignalExecRequest) (*ateworkerpb.SignalExecResponse, error) {
	return nil, errNoExec()
}
