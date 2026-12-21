package dockerbackend

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"psrl.dev/sandboxd/internal/backend"
)

func TestKVMDeviceIsOptIn(t *testing.T) {
	const image = "guest:tested"
	allowed, err := New(Config{KVMImages: []string{image}}, backend.SchedulingDirect)
	if err != nil {
		t.Fatal(err)
	}
	if !allowed.Capabilities().Supports("kvm") {
		t.Fatal("KVM node did not advertise its capability")
	}
	spec := backend.Spec{Source: backend.Source{Kind: "image", Reference: image}}
	host := allowed.createBody(spec, "node", nil)["HostConfig"].(map[string]any)
	if _, ok := host["Devices"]; ok {
		t.Fatal("a regular sandbox was granted device access")
	}
	spec.RequiredFeatures = []string{"host_mount", "kvm"}
	host = allowed.createBody(spec, "node", nil)["HostConfig"].(map[string]any)
	want := []map[string]string{{
		"PathOnHost": "/dev/kvm", "PathInContainer": "/dev/kvm", "CgroupPermissions": "rw",
	}}
	if !reflect.DeepEqual(host["Devices"], want) || host["Privileged"] != nil || host["CapAdd"] != nil {
		t.Fatalf("unexpected KVM permissions: %#v", host)
	}
	pool := warmPool{cfg: WarmPoolConfig{Template: spec}}
	pool.cfg.Template.RequiredFeatures = nil
	if !pool.matches(pool.cfg.Template) || pool.matches(spec) {
		t.Fatal("warm pool must not substitute an ordinary sandbox for a KVM request")
	}
	if _, err := allowed.createPoolEntry(context.Background(), spec); err == nil {
		t.Fatal("a device was granted to a pool entry")
	}
	disabled, err := New(Config{}, backend.SchedulingDirect)
	if err != nil {
		t.Fatal(err)
	}
	if disabled.Capabilities().Supports("kvm") {
		t.Fatal("KVM was enabled by default")
	}
	spec.Source.Reference = "other:latest"
	for _, b := range []*Backend{disabled, allowed} {
		_, err := b.Create(context.Background(), "node", spec, "")
		if err == nil || !strings.Contains(err.Error(), "not allowed to use KVM") {
			t.Fatalf("unlisted image was not refused before Docker access: %v", err)
		}
	}
}

func TestKVMConfiguration(t *testing.T) {
	for _, cfg := range []Config{
		{KVMImages: []string{""}},
		{KVMImages: []string{"guest"}, NetworkMode: "host"},
		{KVMImages: []string{"guest"}, NetworkMode: "container:another"},
	} {
		if _, err := New(cfg, backend.SchedulingDirect); err == nil {
			t.Fatalf("accepted invalid KVM configuration: %+v", cfg)
		}
	}
}
