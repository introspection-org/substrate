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

package dns

import (
	"net/netip"
	"strings"

	"golang.org/x/net/dns/dnsmessage"

	"go.ate.dev/substrate/internal/atunnel/dns/protocol"
)

// syntheticTTL is how many seconds a resolver may cache a synthetic address.
const syntheticTTL = 10

var (
	// syntheticAddress is the address every name gets. It is in 198.18.0.0/15,
	// which RFC 2544 reserves for benchmarking, so it is no real destination.
	// A connection to it is redirected to atunnel like any other, and the
	// egress gateway takes the name from the request's Host or SNI.
	syntheticAddress = netip.AddrFrom4([4]byte{198, 18, 0, 1})

	loopback4 = netip.AddrFrom4([4]byte{127, 0, 0, 1})
	loopback6 = netip.IPv6Loopback()
)

// syntheticAnswer answers q without asking a resolver. An A question gets
// syntheticAddress. Every other question gets a response with no records, so
// a client that asked for AAAA falls back to the A answer. localhost names
// get loopback addresses (RFC 6761 section 6.3). cq is q canonicalized.
func syntheticAnswer(hdr dnsmessage.Header, q, cq dnsmessage.Question) []byte {
	if q.Class != dnsmessage.ClassINET {
		return protocol.NoDataPacket(hdr, q)
	}
	name := strings.TrimSuffix(cq.Name.String(), ".")
	localhost := name == "localhost" || strings.HasSuffix(name, ".localhost")
	switch {
	case q.Type == dnsmessage.TypeA && localhost:
		return protocol.AddressPacket(hdr, q, loopback4, syntheticTTL)
	case q.Type == dnsmessage.TypeAAAA && localhost:
		return protocol.AddressPacket(hdr, q, loopback6, syntheticTTL)
	case q.Type == dnsmessage.TypeA:
		return protocol.AddressPacket(hdr, q, syntheticAddress, syntheticTTL)
	default:
		return protocol.NoDataPacket(hdr, q)
	}
}
