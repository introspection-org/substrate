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

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.ate.dev/substrate/internal/ateinterceptors"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

type execTestStream struct {
	grpc.ServerStream
}

func (execTestStream) Context() context.Context { return context.Background() }

// TestExecRPCsAnswerUnimplemented checks that every exec RPC reaches the
// caller as Unimplemented through the server's interceptors, which turn an
// error that is not an apierror into Internal.
func TestExecRPCsAnswerUnimplemented(t *testing.T) {
	svc := &AteWorkerService{}
	unary := map[string]grpc.UnaryHandler{
		"CreateExec": func(ctx context.Context, _ any) (any, error) {
			return svc.CreateExec(ctx, &ateworkerpb.CreateExecRequest{})
		},
		"WaitExec": func(ctx context.Context, _ any) (any, error) {
			return svc.WaitExec(ctx, &ateworkerpb.WaitExecRequest{})
		},
		"SignalExec": func(ctx context.Context, _ any) (any, error) {
			return svc.SignalExec(ctx, &ateworkerpb.SignalExecRequest{})
		},
	}
	for name, handler := range unary {
		info := &grpc.UnaryServerInfo{FullMethod: "/ateworker.Worker/" + name}
		_, err := ateinterceptors.InternalServerUnaryInterceptor(context.Background(), nil, info, handler)
		if got := status.Code(err); got != codes.Unimplemented {
			t.Errorf("%s = %v (%v), want Unimplemented", name, got, err)
		}
	}
	streams := map[string]grpc.StreamHandler{
		"ReadExecOutput": func(any, grpc.ServerStream) error {
			return svc.ReadExecOutput(&ateworkerpb.ReadExecOutputRequest{}, nil)
		},
		"WriteExecInput": func(any, grpc.ServerStream) error {
			return svc.WriteExecInput(nil)
		},
	}
	for name, handler := range streams {
		info := &grpc.StreamServerInfo{FullMethod: "/ateworker.Worker/" + name}
		err := ateinterceptors.InternalServerStreamInterceptor(svc, execTestStream{}, info, handler)
		if got := status.Code(err); got != codes.Unimplemented {
			t.Errorf("%s = %v (%v), want Unimplemented", name, got, err)
		}
	}
}
