package authz

import (
	"context"
	"testing"

	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

func TestGroupRoles(t *testing.T) {
	gr := NewGroupRoles(GroupRoleConfig{
		AdminGroups:    []string{"k8s-admins"},
		OperatorGroups: []string{"k8s-engineers"},
		ViewerGroups:   []string{"k8s-viewers"},
	})

	ref := store.ObjectRef{Kind: "OCIRepository", Namespace: "flux-system", Name: "apps"}
	eng := Identity{User: "alice", Groups: []string{"/k8s-engineers"}}
	admin := Identity{User: "jared", Groups: []string{"/k8s-admins"}}
	viewer := Identity{User: "bob", Groups: []string{"k8s-viewers"}}

	devCtx := WithClusterTier(context.Background(), "dev")
	prodCtx := WithClusterTier(context.Background(), "prod")

	if ok, _ := gr.Allowed(devCtx, eng, VerbReconcile, ref, false); !ok {
		t.Error("engineer should reconcile in dev")
	}
	if ok, _ := gr.Allowed(devCtx, eng, VerbPromote, ref, false); !ok {
		t.Error("engineer should promote in dev")
	}
	if ok, _ := gr.Allowed(prodCtx, eng, VerbPromote, ref, false); ok {
		t.Error("engineer should NOT promote in prod when OperatorCanProd=false")
	}
	if ok, _ := gr.Allowed(prodCtx, admin, VerbPromote, ref, false); !ok {
		t.Error("admin should promote in prod")
	}
	if ok, _ := gr.Allowed(prodCtx, admin, VerbFreeze, ref, false); !ok {
		t.Error("admin should freeze prod")
	}
	if ok, _ := gr.Allowed(devCtx, viewer, VerbReconcile, ref, false); ok {
		t.Error("viewer should be read-only")
	}
	if ok, _ := gr.Allowed(devCtx, eng, VerbOverrideFreeze, ref, false); ok {
		t.Error("engineer should NOT bypass a freeze, even in dev")
	}
	if ok, _ := gr.Allowed(prodCtx, admin, VerbOverrideFreeze, ref, false); !ok {
		t.Error("admin should be able to bypass a freeze")
	}
}
