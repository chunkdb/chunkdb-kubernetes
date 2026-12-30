package controller

import (
	"context"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
)

const (
	// workers is how many groups have a turn at the same time. A turn can wait some seconds for a server.
	workers = 8
	// turnLimit ends a turn that hangs. It leaves time for the longest statement.
	turnLimit = time.Minute
)

// Scheme has the kinds that the operator reads and writes.
func Scheme() *runtime.Scheme {
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1beta1.AddToScheme(scheme))
	return scheme
}

// CacheOptions limit the cache to the objects of groups in some namespaces, or in all of them.
func CacheOptions(namespaces []string) cache.Options {
	options := cache.Options{ByObject: map[client.Object]cache.ByObject{}}
	member, err := labels.NewRequirement(objects.GroupLabel, selection.Exists, nil)
	utilruntime.Must(err)
	for _, object := range []client.Object{
		&corev1.Pod{}, &corev1.PersistentVolumeClaim{}, &corev1.Service{}, &appsv1.StatefulSet{},
		&policyv1.PodDisruptionBudget{}, &networkingv1.NetworkPolicy{}, &batchv1.CronJob{}, &batchv1.Job{},
	} {
		options.ByObject[object] = cache.ByObject{Label: labels.NewSelector().Add(*member)}
	}
	if len(namespaces) > 0 {
		options.DefaultNamespaces = map[string]cache.Config{}
		for _, namespace := range namespaces {
			options.DefaultNamespaces[namespace] = cache.Config{}
		}
	}
	return options
}

// ClientOptions keep Secrets and ConfigMaps out of the cache. The operator reads the few that it needs by name, so it
// needs no right to list the others.
func ClientOptions() client.Options {
	return client.Options{Cache: &client.CacheOptions{DisableFor: []client.Object{&corev1.Secret{}, &corev1.ConfigMap{}}}}
}

// Watch adds the controller to a manager. A change of an object of a group brings its next turn forward.
func (r *Reconciler) Watch(manager ctrl.Manager) error {
	byLabel := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, object client.Object) []reconcile.Request {
		group := object.GetLabels()[objects.GroupLabel]
		if group == "" {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: object.GetNamespace(), Name: group}}}
	})
	return ctrl.NewControllerManagedBy(manager).
		For(&v1beta1.ChunkdbGroup{}).
		Watches(&corev1.Pod{}, byLabel).
		Watches(&appsv1.StatefulSet{}, byLabel).
		Watches(&corev1.PersistentVolumeClaim{}, byLabel).
		Watches(&batchv1.Job{}, byLabel).
		WithOptions(controller.Options{MaxConcurrentReconciles: workers, ReconciliationTimeout: turnLimit,
			// After an outage of the API server a group is not left alone for long.
			RateLimiter: workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](soon, longest)}).
		Complete(r)
}
