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
	"context"
	"errors"
	"net"
	"net/netip"
	"testing"

	"golang.org/x/net/dns/dnsmessage"

	"go.ate.dev/substrate/internal/atunnel/dns/protocol"
	"go.ate.dev/substrate/internal/proto/ateletpb"
)

// noPolicy fails a test whose relay reads the actor's egress policy.
type noPolicy struct{ t *testing.T }

func (p noPolicy) EgressPolicy(context.Context) (*ateletpb.EgressPolicy, error) {
	p.t.Error("a synthetic relay read the actor's egress policy")
	return nil, errors.New("no policy")
}

func syntheticQuery(t *testing.T, id uint16, name string, qtype dnsmessage.Type) []byte {
	t.Helper()
	return buildTestMessage(t, dnsmessage.Header{ID: id, RecursionDesired: true}, []dnsmessage.Question{{
		Name:  dnsmessage.MustNewName(name),
		Type:  qtype,
		Class: dnsmessage.ClassINET,
	}})
}

// answeredAddresses returns the header of reply and the addresses in its
// answer section.
func answeredAddresses(t *testing.T, reply []byte) (dnsmessage.Header, []netip.Addr) {
	t.Helper()
	var p dnsmessage.Parser
	hdr, err := p.Start(reply)
	if err != nil {
		t.Fatalf("parsing the reply: %v", err)
	}
	if err := p.SkipAllQuestions(); err != nil {
		t.Fatalf("skipping questions: %v", err)
	}
	answers, err := p.AllAnswers()
	if err != nil {
		t.Fatalf("parsing answers: %v", err)
	}
	var addrs []netip.Addr
	for _, a := range answers {
		switch body := a.Body.(type) {
		case *dnsmessage.AResource:
			addrs = append(addrs, netip.AddrFrom4(body.A))
		case *dnsmessage.AAAAResource:
			addrs = append(addrs, netip.AddrFrom16(body.AAAA))
		default:
			t.Errorf("answer record = %T, want an address", a.Body)
		}
		if a.Header.TTL != syntheticTTL {
			t.Errorf("answer TTL = %d, want %d", a.Header.TTL, syntheticTTL)
		}
	}
	return hdr, addrs
}

func TestSyntheticAnswers(t *testing.T) {
	lim := newLimiter()
	h := newDNSHandler(newPendingRequests(lim, newFakeUDPConnPool()), lim, func(dnsmessage.Question) bool {
		t.Error("a synthetic handler checked the query policy")
		return false
	}, nil)
	h.synthetic = true

	tests := []struct {
		name      string
		qname     string
		qtype     dnsmessage.Type
		wantRCode dnsmessage.RCode
		// wantAddr is the one address answered. The zero Addr means no
		// records and an SOA that forbids caching.
		wantAddr netip.Addr
	}{
		{name: "A", qname: "example.com.", qtype: dnsmessage.TypeA, wantAddr: syntheticAddress},
		{name: "A for a name no resolver knows", qname: "db.corp.internal.", qtype: dnsmessage.TypeA, wantAddr: syntheticAddress},
		{name: "A in mixed case", qname: "ExAmPlE.CoM.", qtype: dnsmessage.TypeA, wantAddr: syntheticAddress},
		{name: "AAAA", qname: "example.com.", qtype: dnsmessage.TypeAAAA},
		{name: "TXT", qname: "example.com.", qtype: dnsmessage.TypeTXT},
		{name: "HTTPS", qname: "example.com.", qtype: dnsmessage.TypeHTTPS},
		{name: "localhost A", qname: "localhost.", qtype: dnsmessage.TypeA, wantAddr: loopback4},
		{name: "localhost AAAA", qname: "LocalHost.", qtype: dnsmessage.TypeAAAA, wantAddr: loopback6},
		{name: "localhost subdomain", qname: "app.localhost.", qtype: dnsmessage.TypeA, wantAddr: loopback4},
		{name: "a name that only ends like localhost", qname: "notlocalhost.", qtype: dnsmessage.TypeA, wantAddr: syntheticAddress},
		{name: "zone transfer", qname: "example.com.", qtype: dnsmessage.TypeAXFR, wantRCode: dnsmessage.RCodeNotImplemented},
	}
	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			id := uint16(0x2000 + i)
			act := h.onTCPRequest(syntheticQuery(t, id, tc.qname, tc.qtype))
			if act.kind != actionReply {
				t.Fatalf("action = %s, want %s", act.kind, actionReply)
			}
			hdr, addrs := answeredAddresses(t, act.payload)
			if hdr.ID != id || !hdr.Response || hdr.RCode != tc.wantRCode {
				t.Errorf("reply header = %+v, want a response to %#x with RCode %v", hdr, id, tc.wantRCode)
			}
			if tc.wantRCode != dnsmessage.RCodeSuccess {
				return
			}
			if !tc.wantAddr.IsValid() {
				if len(addrs) != 0 {
					t.Errorf("answered %v, want no records", addrs)
				}
				var p dnsmessage.Parser
				if _, err := p.Start(act.payload); err != nil {
					t.Fatal(err)
				}
				checkUncacheableNegativeAnswer(t, &p)
				return
			}
			if len(addrs) != 1 || addrs[0] != tc.wantAddr {
				t.Errorf("answered %v, want %v", addrs, tc.wantAddr)
			}
		})
	}
}

// A synthetic relay has no upstream resolver, so every reply here is its own.
func TestSyntheticRelayAnswersOverUDPAndTCP(t *testing.T) {
	_, udpAddr, tcpAddr := serveLoopbackWithPolicy(t, NewSyntheticRelay(), noPolicy{t})

	udp, err := net.Dial("udp", udpAddr.String())
	if err != nil {
		t.Fatal(err)
	}
	defer udp.Close()
	if _, err := udp.Write(syntheticQuery(t, 0x3001, "example.com.", dnsmessage.TypeA)); err != nil {
		t.Fatal(err)
	}
	if hdr, addrs := answeredAddresses(t, readWithin(t, udp)); hdr.ID != 0x3001 || len(addrs) != 1 || addrs[0] != syntheticAddress {
		t.Errorf("UDP reply %#x answered %v, want %#x and %v", hdr.ID, addrs, 0x3001, syntheticAddress)
	}

	// Two queries on one connection, as a resolver asking for A and AAAA sends.
	tcp, err := net.Dial("tcp", tcpAddr.String())
	if err != nil {
		t.Fatal(err)
	}
	defer tcp.Close()
	for _, q := range []struct {
		id    uint16
		qtype dnsmessage.Type
		want  int
	}{
		{id: 0x3002, qtype: dnsmessage.TypeA, want: 1},
		{id: 0x3003, qtype: dnsmessage.TypeAAAA, want: 0},
	} {
		if err := protocol.WriteTCPFrame(tcp, syntheticQuery(t, q.id, "example.com.", q.qtype)); err != nil {
			t.Fatal(err)
		}
		reply, err := protocol.ReadTCPFrame(tcp)
		if err != nil {
			t.Fatalf("reading the TCP reply to %#x: %v", q.id, err)
		}
		if hdr, addrs := answeredAddresses(t, reply); hdr.ID != q.id || len(addrs) != q.want {
			t.Errorf("TCP reply %#x answered %v, want %#x and %d records", hdr.ID, addrs, q.id, q.want)
		}
	}
}
