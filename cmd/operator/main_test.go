package main

import "testing"

func TestParse(t *testing.T) {
	t.Setenv("POD_NAMESPACE", "operators")
	s, err := parse([]string{"--leader-elect", "--watch-namespaces=maps,tiles", "--pod-labels=a=b,c=d"})
	if err != nil || !s.elect || s.namespace != "operators" || s.spaces != "maps,tiles" || s.domain != "cluster.local" {
		t.Errorf("%+v, %v", s, err)
	}
	if _, err := parse([]string{"serve"}); err == nil {
		t.Error("an unknown argument is accepted")
	}
	t.Setenv("POD_NAMESPACE", "")
	if _, err := parse(nil); err == nil {
		t.Error("the operator starts without its namespace")
	}
}
