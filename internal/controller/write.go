package controller

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"
	"reflect"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
)

const (
	// writtenAnnotation holds the hash of an object as the operator wrote it.
	writtenAnnotation = "chunkdb.eventvoid.dev/written"
	// rewriteAfter is the pause before the operator writes the same object once more. Something in the cluster that
	// changes each write would keep it busy without end.
	rewriteAfter = 5 * time.Minute
)

func kindOf(object client.Object) string {
	if kind := object.GetObjectKind().GroupVersionKind().Kind; kind != "" {
		return kind
	}
	return reflect.TypeOf(object).Elem().Name()
}

// owner says what is wrong with an object that has a name of the group, or nil if it is one of the group.
func (w *work) owner(group *v1beta1.ChunkdbGroup, object client.Object) *problem {
	if owner := metav1.GetControllerOf(object); owner != nil {
		switch {
		case owner.UID == group.UID:
			return nil
		case owner.Kind == "ChunkdbGroup" && owner.Name == group.Name:
			return trouble(reasonOldObject, "%s belongs to an earlier resource with this name, and Kubernetes has not deleted it yet", nameOf(object))
		}
	} else if labels := object.GetLabels(); labels[objects.GroupLabel] == group.Name && labels["app.kubernetes.io/managed-by"] == "chunkdb-operator" {
		return nil // Volumes and Secrets have no owner.
	}
	return ask(reasonNameTaken, "%s exists and is not of this group; delete it or give the group another name", nameOf(object))
}

// create makes an object that does not exist. Two operators can never both succeed.
func (w *work) create(ctx context.Context, object client.Object) error {
	err := w.Client.Create(ctx, object)
	if !apierrors.IsAlreadyExists(err) {
		return failure("create", object, err)
	}
	present := object.DeepCopyObject().(client.Object)
	if err := w.Direct.Get(ctx, client.ObjectKeyFromObject(object), present); err != nil {
		return failure("read", object, err)
	}
	if p := w.owner(w.known, present); p != nil {
		return p
	}
	return errStale
}

// ensure makes an object or brings it back to its wanted form. It writes nothing if nothing differs.
func (w *work) ensure(ctx context.Context, group *v1beta1.ChunkdbGroup, wanted client.Object) (bool, error) {
	hash := hashOf(wanted)
	notes := maps.Clone(wanted.GetAnnotations())
	if notes == nil {
		notes = map[string]string{}
	}
	notes[writtenAnnotation] = hash
	wanted.SetAnnotations(notes)

	present := wanted.DeepCopyObject().(client.Object)
	switch err := w.Client.Get(ctx, client.ObjectKeyFromObject(wanted), present); {
	case apierrors.IsNotFound(err):
		return true, w.create(ctx, wanted)
	case err != nil:
		return false, failure("read", wanted, err)
	}
	if p := w.owner(group, present); p != nil {
		return false, p
	}
	changed := present.DeepCopyObject().(client.Object)
	overlay(changed, wanted)
	if present.GetAnnotations()[writtenAnnotation] == hash && equality.Semantic.DeepDerivative(changed, present) {
		return false, nil
	}
	key := kindOf(wanted) + "/" + wanted.GetName()
	if last := w.memory.written[key]; last.hash == hash && w.Clock.Now().Sub(last.at) < rewriteAfter {
		return false, nil
	}
	w.memory.written[key] = writing{hash, w.Clock.Now()}
	return true, failure("change", wanted, w.Client.Update(ctx, changed))
}

// overlay puts the part of an object that the operator decides over the present one.
func overlay(present, wanted client.Object) {
	labels, notes := maps.Clone(present.GetLabels()), maps.Clone(present.GetAnnotations())
	if labels == nil {
		labels = map[string]string{}
	}
	if notes == nil {
		notes = map[string]string{}
	}
	maps.Copy(labels, wanted.GetLabels())
	maps.Copy(notes, wanted.GetAnnotations())
	present.SetLabels(labels)
	present.SetAnnotations(notes)
	switch p := present.(type) {
	case *corev1.Service:
		spec := wanted.(*corev1.Service).Spec
		p.Spec.Type, p.Spec.Selector, p.Spec.Ports = spec.Type, spec.Selector, spec.Ports
		p.Spec.PublishNotReadyAddresses = spec.PublishNotReadyAddresses
	case *corev1.ConfigMap:
		p.Data = wanted.(*corev1.ConfigMap).Data
	case *networkingv1.NetworkPolicy:
		p.Spec = wanted.(*networkingv1.NetworkPolicy).Spec
	case *policyv1.PodDisruptionBudget:
		p.Spec.MinAvailable, p.Spec.Selector = wanted.(*policyv1.PodDisruptionBudget).Spec.MinAvailable, wanted.(*policyv1.PodDisruptionBudget).Spec.Selector
		p.Spec.MaxUnavailable = nil
	case *batchv1.CronJob:
		p.Spec = wanted.(*batchv1.CronJob).Spec
	case *unstructured.Unstructured:
		p.Object["spec"] = wanted.(*unstructured.Unstructured).Object["spec"]
	}
}

func hashOf(object client.Object) string {
	data, err := json.Marshal(object)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:8])
}

// delete deletes exactly the object that was read, and only while nobody changed it.
func (w *work) delete(ctx context.Context, object client.Object) error {
	uid, version := object.GetUID(), object.GetResourceVersion()
	return failure("delete", object, w.Client.Delete(ctx, object, client.Preconditions{UID: &uid, ResourceVersion: &version}))
}

// short cuts a text for a status or an event.
func short(text string) string {
	const limit = 1000 // An event takes 1024 bytes.
	text = strings.ToValidUTF8(text, "")
	if len(text) <= limit {
		return text
	}
	return strings.ToValidUTF8(text[:limit], "") + "..."
}
