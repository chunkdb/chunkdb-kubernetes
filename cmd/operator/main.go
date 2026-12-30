// Command operator runs the replication groups that the ChunkdbGroup resources of a cluster describe.
package main

import (
	"crypto/rand"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/klog/v2"
	"k8s.io/klog/v2/textlogger"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"github.com/chunkdb/chunkdb-kubernetes/internal/controller"
	"github.com/chunkdb/chunkdb-kubernetes/internal/objects"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "chunkdb-operator:", err)
		os.Exit(1)
	}
}

// settings are the flags. They hold nothing secret.
type settings struct {
	elect             bool
	domain, spaces    string
	health, metrics   string
	namespace, labels string
	image             string
}

func parse(args []string) (settings, error) {
	var s settings
	flags := flag.NewFlagSet("chunkdb-operator", flag.ContinueOnError)
	flags.BoolVar(&s.elect, "leader-elect", false, "work only while this replica holds the lease")
	flags.StringVar(&s.domain, "cluster-domain", "cluster.local", "the domain of the cluster, for the names in certificates")
	flags.StringVar(&s.spaces, "watch-namespaces", "", "the namespaces whose groups the operator runs, with commas; empty for all")
	flags.StringVar(&s.health, "health-probe-bind-address", ":8081", "the address of /healthz and /readyz")
	flags.StringVar(&s.metrics, "metrics-bind-address", ":8080", "the address of /metrics, or 0 for none")
	flags.StringVar(&s.namespace, "namespace", os.Getenv("POD_NAMESPACE"), "the namespace of the operator itself")
	flags.StringVar(&s.labels, "pod-labels", "", "the labels of the pods of the operator, for the network policies of the groups, as key=value with commas")
	flags.StringVar(&s.image, "image", "", "the image of the operator itself, which the backup jobs of the groups use too")
	if err := flags.Parse(args); err != nil {
		return s, err
	}
	if flags.NArg() > 0 {
		return s, fmt.Errorf("unknown argument %q", flags.Arg(0))
	}
	if s.namespace == "" {
		return s, fmt.Errorf("the namespace of the operator is not known; set POD_NAMESPACE or --namespace")
	}
	return s, nil
}

func run(args []string) error {
	s, err := parse(args)
	if err != nil {
		return err
	}
	pods, err := labels.ConvertSelectorToLabelsMap(s.labels)
	if err != nil {
		return fmt.Errorf("--pod-labels: %w", err)
	}
	logger := textlogger.NewLogger(textlogger.NewConfig())
	log.SetLogger(logger)
	klog.SetLogger(logger)

	config, err := ctrl.GetConfig()
	if err != nil {
		return err
	}
	clock := controller.NewClock()
	config.Wrap(clock.Watch)
	config.UserAgent = "chunkdb-operator"

	var spaces []string
	if s.spaces != "" {
		spaces = strings.Split(s.spaces, ",")
	}
	lease, renew, retry := 15*time.Second, 10*time.Second, 2*time.Second
	manager, err := ctrl.NewManager(config, ctrl.Options{
		Scheme: controller.Scheme(),
		Cache:  controller.CacheOptions(spaces),
		Client: controller.ClientOptions(),
		// A replica that cannot renew its lease ends itself before another one can take it.
		LeaderElection: s.elect, LeaderElectionID: "chunkdb-operator", LeaderElectionNamespace: s.namespace,
		LeaderElectionReleaseOnCancel: true, LeaseDuration: &lease, RenewDeadline: &renew, RetryPeriod: &retry,
		HealthProbeBindAddress: s.health,
		Metrics:                metricsserver.Options{BindAddress: s.metrics},
	})
	if err != nil {
		return err
	}
	if err := manager.AddHealthzCheck("ping", healthz.Ping); err != nil {
		return err
	}
	if err := manager.AddReadyzCheck("ping", healthz.Ping); err != nil {
		return err
	}
	reconciler := &controller.Reconciler{
		Client: manager.GetClient(), Direct: manager.GetAPIReader(), Events: manager.GetEventRecorder("chunkdb-operator"),
		Clock: clock, Connect: controller.Connect, Random: rand.Reader,
		Operator: objects.Operator{Namespace: s.namespace, PodLabels: pods, Image: s.image, ClusterDomain: s.domain},
	}
	if err := reconciler.Watch(manager); err != nil {
		return err
	}
	return manager.Start(ctrl.SetupSignalHandler())
}
