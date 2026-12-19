package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"testing"

	"gopkg.in/yaml.v3"
)

// The Kubernetes manifests must fit together and contain a config that works: pod
// names are node IDs, and addresses go through the headless service.
func TestKubernetesManifests(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/kubernetes/kvstore.yaml")
	if err != nil {
		t.Fatal(err)
	}
	type object struct {
		Kind     string
		Metadata struct{ Name string }
		Data     map[string]string
		Spec     struct {
			ServiceName string `yaml:"serviceName"`
			Replicas    int
			Ports       []struct{ Port int }
		}
	}
	objects := map[string]object{}
	for dec := yaml.NewDecoder(bytes.NewReader(raw)); ; {
		var o object
		if err := dec.Decode(&o); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		objects[o.Kind+"/"+o.Metadata.Name] = o
	}

	set, ok := objects["StatefulSet/kvstore"]
	if !ok {
		t.Fatal("no StatefulSet named kvstore")
	}
	if _, ok := objects["Service/"+set.Spec.ServiceName]; !ok {
		t.Errorf("no Service named %q", set.Spec.ServiceName)
	}
	cfg, err := loadConfig([]byte(objects["ConfigMap/kvstore-config"].Data["config.yaml"]))
	if err != nil {
		t.Fatalf("config.yaml in the ConfigMap: %v", err)
	}
	if len(cfg.Cluster.Nodes) != set.Spec.Replicas {
		t.Errorf("%d nodes configured for %d replicas", len(cfg.Cluster.Nodes), set.Spec.Replicas)
	}
	for i, n := range cfg.Cluster.Nodes {
		pod := fmt.Sprintf("kvstore-%d", i)
		if want := fmt.Sprintf("%s.%s:%d", pod, set.Spec.ServiceName, cfg.Server.GrpcPort); n.Id != pod || n.GrpcAddr != want {
			t.Errorf("node %d is %s at %s, want %s at %s", i, n.Id, n.GrpcAddr, pod, want)
		}
	}
	if got := objects["Service/kvstore"].Spec.Ports; len(got) != 1 || got[0].Port != cfg.Server.HttpPort {
		t.Errorf("client service ports = %v, want %d", got, cfg.Server.HttpPort)
	}
}
