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

package authz

import (
	"context"

	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/principal"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/reflection/grpc_reflection_v1alpha"
)

// UnaryServerInterceptor returns a gRPC unary interceptor that enforces per-RPC
// permissions registered in defaultRPCPermissions using authorizer. An RPC
// with no rule is denied.
func UnaryServerInterceptor(authorizer *Authorizer) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if IsBypassed(ctx) {
			return handler(ctx, req)
		}
		rule, registered := defaultRPCPermissions[info.FullMethod]
		if registered && rule.authorizedInHandler != "" {
			return handler(ctx, req)
		}
		if !registered {
			return nil, apierror.PermissionDenied("permission denied: no authorization rule for %s", info.FullMethod)
		}

		// Authenticate first, so an unauthenticated caller gets Unauthenticated
		// rather than a validation error for its request.
		if p, ok := principal.FromContext(ctx); !ok || p.ID == "" {
			return nil, apierror.Unauthenticated("unauthenticated: missing principal in context")
		}
		checks, err := rule.extract(req)
		if err != nil {
			return nil, err
		}
		for _, c := range checks {
			if err := authorizer.Check(ctx, c.relation, c.object); err != nil {
				return nil, err
			}
		}

		return handler(ctx, req)
	}
}

// openStreams lists the streaming RPCs ate-api-server serves to any
// authenticated caller. gRPC reflection is open like Kubernetes API discovery:
// it returns only the served API schema, which is public in
// api/ateapi/v1/ateapi.proto.
var openStreams = map[string]bool{
	grpc_reflection_v1.ServerReflection_ServerReflectionInfo_FullMethodName:      true,
	grpc_reflection_v1alpha.ServerReflection_ServerReflectionInfo_FullMethodName: true,
}

// StreamServerInterceptor returns a gRPC stream interceptor that enforces the
// permission a streaming RPC registered with streamRule in
// defaultRPCPermissions, using authorizer. It checks the stream's first
// message before the handler receives it, so a server-streaming RPC is
// authorized on its request and a client-streaming RPC on its first frame.
// Every other stream is denied, except those in openStreams.
func StreamServerInterceptor(authorizer *Authorizer) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if openStreams[info.FullMethod] {
			return handler(srv, ss)
		}
		rule, registered := defaultRPCPermissions[info.FullMethod]
		if !registered || !rule.stream {
			return apierror.PermissionDenied("permission denied: no authorization rule for %s", info.FullMethod)
		}
		ctx := ss.Context()
		if IsBypassed(ctx) {
			return handler(srv, ss)
		}
		// Authenticate first, so an unauthenticated caller gets Unauthenticated
		// rather than a validation error for its first message.
		if p, ok := principal.FromContext(ctx); !ok || p.ID == "" {
			return apierror.Unauthenticated("unauthenticated: missing principal in context")
		}
		return handler(srv, &authorizedStream{ServerStream: ss, authorize: func(msg any) error {
			checks, err := rule.extract(msg)
			if err != nil {
				return err
			}
			for _, c := range checks {
				if err := authorizer.Check(ctx, c.relation, c.object); err != nil {
					return err
				}
			}
			return nil
		}})
	}
}

// authorizedStream authorizes the caller on the first message it receives. A
// handler receives from one goroutine at a time, which is all that reads
// authorized.
type authorizedStream struct {
	grpc.ServerStream
	authorize  func(msg any) error
	authorized bool
}

func (s *authorizedStream) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	if s.authorized {
		return nil
	}
	if err := s.authorize(m); err != nil {
		return err
	}
	s.authorized = true
	return nil
}
