package controller

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
)

// The record of the planner is a part of the status. recordOf and note translate between both without a loss, except
// for parts of a second.

func recordOf(s v1beta1.ChunkdbGroupStatus) plan.Record {
	rec := plan.Record{
		GroupID: s.GroupID, Configuration: uint64(s.ConfigurationIndex), LogVersion: uint64(s.LogVersion),
		LogFeatures: uint64(s.LogFeatures), Release: releaseOf(s.Release), NextMember: int(s.NextMember),
	}
	for _, m := range s.Members {
		if rec.Members == nil {
			rec.Members = map[string]plan.MemberRecord{}
		}
		note := plan.MemberRecord{Identity: m.Identity, Listed: m.Joined, Voter: m.Voter}
		if m.Claim != nil {
			note.ClaimUID = string(m.Claim.UID)
		}
		rec.Members[m.Name] = note
	}
	if b := s.Bootstrap; b != nil {
		rec.Bootstrap = &plan.Bootstrap{Mode: plan.BootstrapMode(b.Phase), Founder: b.Founder, Members: slices.Clone(b.Members), Restored: b.Restored}
	}
	if o := s.Operation; o != nil {
		rec.Operation = &plan.Operation{Kind: plan.OperationKind(o.Kind), Target: o.Target, Successor: o.Successor,
			PodUID: string(o.PodUID), Since: o.Since.UTC()}
	}
	if u := s.Update; u != nil {
		rec.Update = &plan.Update{From: u.From, To: u.To, Reads: uint64(u.Reads), Knows: uint64(u.Knows)}
		for _, n := range u.Soak {
			if rec.Update.Soak == nil {
				rec.Update.Soak = map[string]plan.Soak{}
			}
			soak := plan.Soak{PodUID: string(n.PodUID), SeenAt: n.SeenAt.UTC()}
			if n.ReadySince != nil {
				soak.ReadySince = n.ReadySince.UTC()
			}
			rec.Update.Soak[n.Member] = soak
		}
	}
	return rec
}

// note writes the record to a status and leaves the rest of the status alone.
func note(s *v1beta1.ChunkdbGroupStatus, rec plan.Record) {
	s.GroupID, s.ConfigurationIndex, s.LogVersion = rec.GroupID, int64(rec.Configuration), int64(rec.LogVersion)
	s.LogFeatures = int64(rec.LogFeatures)
	s.Release, s.NextMember = releaseText(rec.Release), int32(rec.NextMember)
	s.Members, s.Bootstrap, s.Operation, s.Update = nil, nil, nil, nil
	for _, name := range slices.SortedFunc(maps.Keys(rec.Members), byNumber) {
		m := rec.Members[name]
		member := v1beta1.MemberStatus{Name: name, Identity: m.Identity, Joined: m.Listed, Voter: m.Voter}
		if m.ClaimUID != "" {
			member.Claim = &v1beta1.ClaimReference{Name: objects.ClaimName(name), UID: types.UID(m.ClaimUID)}
		}
		s.Members = append(s.Members, member)
	}
	if b := rec.Bootstrap; b != nil {
		s.Bootstrap = &v1beta1.BootstrapStatus{Phase: string(b.Mode), Founder: b.Founder, Members: slices.Clone(b.Members),
			FounderClaimUID: types.UID(rec.Members[b.Founder].ClaimUID), Restored: b.Restored}
	}
	if o := rec.Operation; o != nil {
		s.Operation = &v1beta1.OperationStatus{Kind: string(o.Kind), Target: o.Target, Successor: o.Successor,
			PodUID: types.UID(o.PodUID), Since: metav1.NewTime(o.Since)}
	}
	if u := rec.Update; u != nil {
		s.Update = &v1beta1.UpdateStatus{From: u.From, To: u.To, Reads: int64(u.Reads), Knows: int64(u.Knows)}
		for _, name := range slices.SortedFunc(maps.Keys(u.Soak), byNumber) {
			n := u.Soak[name]
			soak := v1beta1.SoakStatus{Member: name, PodUID: types.UID(n.PodUID), SeenAt: metav1.NewTime(n.SeenAt)}
			if !n.ReadySince.IsZero() {
				soak.ReadySince = &metav1.Time{Time: n.ReadySince}
			}
			s.Update.Soak = append(s.Update.Soak, soak)
		}
	}
}

// byNumber puts world-9 before world-10.
func byNumber(a, b string) int {
	return cmp.Or(cmp.Compare(len(a), len(b)), cmp.Compare(a, b))
}

func releaseOf(text string) plan.Release {
	var r plan.Release
	if n, err := fmt.Sscanf(text, "%d.%d.%d", &r.Major, &r.Minor, &r.Patch); n != 3 || err != nil {
		return plan.Release{}
	}
	return r
}

func releaseText(r plan.Release) string {
	if r == (plan.Release{}) {
		return ""
	}
	return fmt.Sprintf("%d.%d.%d", r.Major, r.Minor, r.Patch)
}
