package objects

import (
	"maps"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/chunkdb/chunkdb-kubernetes/api/v1beta1"
)

// PodMonitor lets the Prometheus operator find the exporters. It is nil if the group wants none.
func PodMonitor(group *v1beta1.ChunkdbGroup) *unstructured.Unstructured {
	if !group.Spec.Monitoring.PodMonitor {
		return nil
	}
	selector := map[string]any{}
	for key, value := range GroupSelector(group) {
		selector[key] = value
	}
	object := custom("monitoring.coreos.com/v1", "PodMonitor", map[string]any{
		"selector": map[string]any{"matchLabels": selector},
		"podMetricsEndpoints": []any{map[string]any{
			"port":     metricsPortName,
			"interval": "15s",
			// The dashboards and alerts of chunkdb expect this name.
			"relabelings": []any{map[string]any{"targetLabel": "job", "replacement": "chunkdb"}},
		}},
	})
	meta := owned(group, group.Name)
	all := maps.Clone(group.Spec.Monitoring.PodMonitorLabels)
	if all == nil {
		all = map[string]string{}
	}
	maps.Copy(all, meta.Labels)
	meta.Labels = all
	setMeta(object, meta)
	return object
}

func custom(apiVersion, kind string, spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{"apiVersion": apiVersion, "kind": kind, "spec": spec}}
}

func setMeta(object *unstructured.Unstructured, meta metav1.ObjectMeta) {
	object.SetName(meta.Name)
	object.SetNamespace(meta.Namespace)
	object.SetLabels(meta.Labels)
	object.SetOwnerReferences(meta.OwnerReferences)
}
