package controller

import (
	"context"
	"fmt"
	"math/bits"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
	"github.com/chunkdb/chunkdb-kubernetes/internal/plan"
)

// report writes the status: the record of the planner, what the servers say, and what the operator does or waits for.
// It writes only if something differs, and only over the version that was read. stop is why the step did not happen, and
// aside is a problem of the upkeep, which holds no step up.
func (w *work) report(ctx context.Context, l *look, d plan.Decision, stop, aside *problem) error {
	rec := l.seen.Record
	if d.Step.Kind == plan.StepWriteRecord && stop == nil {
		rec = *d.Step.Record
	}
	trouble := stop
	if trouble == nil {
		trouble = aside
	}
	group := l.group.DeepCopy()
	group.Status = *w.statusOf(l, rec, d, trouble)
	w.events(l, &group.Status, d, trouble)
	if equality.Semantic.DeepEqual(group.Status, l.group.Status) {
		return nil
	}
	return failure("change the status of", group, w.Client.Status().Update(ctx, group))
}

func (w *work) statusOf(l *look, rec plan.Record, d plan.Decision, trouble *problem) *v1beta1.ChunkdbGroupStatus {
	s := l.group.Status.DeepCopy()
	note(s, rec)
	s.ObservedGeneration = l.group.Generation
	leader, leads := l.leader()
	// Without a leader the last known one and its term stay out, because nobody confirms them.
	s.Leader, s.Term, s.FailuresTolerated = "", 0, nil
	if leads {
		s.Leader, s.Term = leader.Target.Member, int64(leader.Server.Term)
		s.FailuresTolerated = ptr.To(int32(leader.Server.Tolerated))
	}
	for i := range s.Members {
		m := &s.Members[i]
		if !l.numbered(m.Name) {
			continue
		}
		m.Endpoint = objects.Endpoint(l.group, m.Name)
		if r, ok := l.readings[m.Name]; ok && r.Server != nil {
			if m.Role = r.Role; m.Role == "" {
				m.Role = string(r.Server.State)
			}
		}
		if claim := l.seen.Members[m.Name].Claim; claim != nil && !claim.Labels.RetiredAt.IsZero() && !m.Voter {
			m.Role = roleLeft
		}
		if pod := l.seen.Members[m.Name].Pod; pod != nil {
			m.Image = pod.Template.Image
		}
		if leads {
			for _, p := range leader.Server.Progress {
				// A lag that comes and goes under load is no news. The highest bit is enough of a larger one, or each
				// turn would write a new number.
				if p.Name == m.Name && p.Lag > readerLag {
					m.Lag = ptr.To(int64(1) << (bits.Len64(p.Lag) - 1))
				}
			}
		}
	}
	if u := s.Update; u != nil {
		u.RollbackPossible = plan.CanReturn(l.seen)
		for _, m := range s.Members {
			if m.Voter && m.Image == u.To {
				u.Done = append(u.Done, m.Name)
			}
		}
	}
	if s.Operation != nil {
		switch {
		case trouble != nil:
			s.Operation.Step, s.Operation.Waiting = string(d.Step.Kind), short(trouble.message)
		case d.Step.Kind == plan.StepWait:
			s.Operation.Waiting = short(d.Message)
		default:
			s.Operation.Step = string(d.Step.Kind)
		}
	}
	w.conditions(l, s, rec, d, trouble, leads)
	return s
}

func (w *work) conditions(l *look, s *v1beta1.ChunkdbGroupStatus, rec plan.Record, d plan.Decision, trouble *problem, leads bool) {
	set := func(kind string, on bool, reason, message string) {
		status := metav1.ConditionFalse
		if on {
			status = metav1.ConditionTrue
		}
		meta.SetStatusCondition(&s.Conditions, metav1.Condition{
			Type: kind, Status: status, Reason: reason, Message: short(message), ObservedGeneration: l.group.Generation,
			LastTransitionTime: metav1.NewTime(l.seen.Now),
		})
	}

	young := rec.GroupID == "" || rec.Bootstrap != nil
	switch {
	case leads:
		set(v1beta1.ConditionAvailable, true, "Leader", s.Leader+" leads and takes writes")
	case young:
		set(v1beta1.ConditionAvailable, false, "Creating", "the group is being created")
	default:
		set(v1beta1.ConditionAvailable, false, string(plan.ReasonNoLeader), "no member that answers leads and takes writes")
	}

	voters := 0
	for _, m := range rec.Members {
		if m.Voter {
			voters++
		}
	}
	complete := leads && voters == l.want.Members && int(*s.FailuresTolerated) >= (voters-1)/2
	sick, leftovers, reason := sorted(d.Warnings)
	switch {
	case len(sick) > 0:
		set(v1beta1.ConditionHealthy, false, string(reason), strings.Join(append(sick, leftovers...), "; "))
	case complete:
		texts := append([]string{fmt.Sprintf("all %d members have a vote and keep up", voters)}, leftovers...)
		set(v1beta1.ConditionHealthy, true, "AllMembersFollow", strings.Join(texts, "; "))
	case young:
		set(v1beta1.ConditionHealthy, false, "Creating", "not all members have a vote yet")
	default:
		set(v1beta1.ConditionHealthy, false, "MembersMissing", fmt.Sprintf("the group has %d voters and wants %d, or one of them does not keep up", voters, l.want.Members))
	}

	switch {
	case trouble != nil:
		set(v1beta1.ConditionProgressing, false, trouble.reason, trouble.message)
	case d.Stalled:
		set(v1beta1.ConditionProgressing, false, string(plan.ReasonStalled), d.Message)
	case d.Step.Kind == plan.StepNone, d.Reason == plan.ReasonPaused, d.NeedsDecision:
		set(v1beta1.ConditionProgressing, false, string(d.Reason), d.Message)
	case d.Step.Kind == plan.StepWait:
		set(v1beta1.ConditionProgressing, true, string(d.Reason), d.Message)
	default:
		set(v1beta1.ConditionProgressing, true, reasonWorking, d.Message)
	}

	switch {
	case trouble != nil && trouble.person:
		set(v1beta1.ConditionNeedsDecision, true, trouble.reason, trouble.message)
	case d.NeedsDecision:
		set(v1beta1.ConditionNeedsDecision, true, string(d.Reason), d.Message)
	default:
		set(v1beta1.ConditionNeedsDecision, false, "NoQuestion", "the operator asks nothing")
	}

	w.certificateCondition(l, set)

	if l.group.Spec.Backup != nil {
		set(v1beta1.ConditionBackupRecent, false, reasonNotBuilt, "this version of the operator makes no backups; use the schedule of the chart chunkdb as a pattern")
	} else {
		meta.RemoveStatusCondition(&s.Conditions, v1beta1.ConditionBackupRecent)
	}
}

// roleLeft is the role of a member that has left the group. Its volume stays for seven days.
const roleLeft = "left"

// certificateCondition says until when the certificate of the servers is valid, and what is wrong with it.
func (w *work) certificateCondition(l *look, set func(kind string, on bool, reason, message string)) {
	s := l.shared
	if s == nil || s.leaf == nil {
		return // There is none yet.
	}
	const kind = v1beta1.ConditionCertificateValid
	ends := "the certificate of the servers ends on " + s.ends.UTC().Format(time.DateOnly)
	var missing []string
	if l.group.Spec.TLS == nil || l.group.Spec.TLS.SecretName == "" {
		for _, name := range objects.CertificateNames(l.group, w.Operator.ClusterDomain) {
			if !slices.Contains(s.leaf.DNSNames, name) {
				missing = append(missing, name)
			}
		}
	}
	old := w.oldCertificates(l)
	switch {
	case s.problem != nil && (s.problem.reason == reasonCertificate || s.problem.reason == reasonOtherSecret):
		set(kind, false, s.problem.reason, s.problem.message)
	case s.ends.Sub(l.seen.Now) < certificateWarning:
		set(kind, false, reasonCertificateEnd, ends+"; "+wayOut(l.group))
	case len(old) > 0:
		set(kind, false, reasonNotShown, "these members still show another certificate than the one in the Secret "+objects.TLSSecret(l.group)+
			", and the operator starts them again one after another if that lasts: "+strings.Join(old, ", "))
	case len(missing) > 0:
		set(kind, false, reasonNames, "the certificate does not have these names: "+strings.Join(missing, ", ")+"; "+wayOut(l.group))
	default:
		if len(certificatesOf(s.bundle)) > len(certificatesOf(s.ca)) {
			ends += fmt.Sprintf("; the ConfigMap %s has an earlier CA too, until you delete it and the operator makes it again", objects.CAConfigMap(l.group.Name))
		}
		set(kind, true, "Valid", ends)
	}
}

// sorted takes the warnings about the members of the group apart from those about things that the group works without,
// such as the volume of a former member. The reason is the first one of the members.
func sorted(warnings []plan.Warning) (sick, leftovers []string, reason plan.Reason) {
	for _, warning := range warnings {
		text := warning.Member + ": " + warning.Message
		switch warning.Reason {
		case plan.ReasonPodKept, plan.ReasonVolumeKept, plan.ReasonVolumeFixed:
			leftovers = append(leftovers, text)
			continue
		}
		if sick = append(sick, text); reason == "" {
			reason = warning.Reason
		}
	}
	return sick, leftovers, reason
}

// events tells people what changed. The same text comes only once in a row.
func (w *work) events(l *look, now *v1beta1.ChunkdbGroupStatus, d plan.Decision, trouble *problem) {
	say := func(topic, kind, reason, action, text string) {
		if w.memory.told[topic] == text {
			return
		}
		if w.memory.told[topic] = text; text != "" {
			w.Events.Eventf(l.group, nil, kind, reason, action, "%s", short(text))
		}
	}
	question, stands := "", ""
	switch {
	case trouble != nil && trouble.person:
		question = trouble.message
	case trouble != nil:
		stands = trouble.message
	case d.NeedsDecision:
		question = d.Message
	case d.Stalled:
		stands = d.Message
	}
	sick, leftovers, _ := sorted(d.Warnings)
	for _, c := range now.Conditions {
		if c.Type == v1beta1.ConditionCertificateValid && c.Status == metav1.ConditionFalse {
			say("certificate", corev1.EventTypeWarning, c.Reason, "CheckCertificate", c.Message)
		}
	}
	// The beginning and the end of the work with a member are news. Its single steps are too, below.
	if d.Step.Kind == plan.StepWriteRecord && trouble == nil {
		before, after := l.seen.Record.Operation, d.Step.Record.Operation
		switch {
		case after != nil && (before == nil || *before != *after):
			say("operation", corev1.EventTypeNormal, string(after.Kind), "Begin", d.Message)
		case after == nil && before != nil:
			say("operation", corev1.EventTypeNormal, string(before.Kind), "End", d.Message)
		}
	}
	say("question", corev1.EventTypeWarning, v1beta1.ConditionNeedsDecision, "Wait", question)
	say("stands", corev1.EventTypeWarning, "Stands", "Wait", stands)
	say("warnings", corev1.EventTypeWarning, "Unhealthy", "Look", strings.Join(sick, "; "))
	say("leftovers", corev1.EventTypeNormal, "Leftover", "Look", strings.Join(leftovers, "; "))
	if trouble == nil && !quiet[d.Step.Kind] {
		say("step", corev1.EventTypeNormal, string(d.Step.Kind), string(d.Step.Kind), d.Message)
	}
}

// quiet are the steps that change nothing that a person has to know of. The status has their results.
var quiet = map[plan.StepKind]bool{
	plan.StepNone: true, plan.StepWait: true, plan.StepRefresh: true, plan.StepWriteRecord: true, plan.StepLabelClaim: true, plan.StepSetBudget: true,
}
