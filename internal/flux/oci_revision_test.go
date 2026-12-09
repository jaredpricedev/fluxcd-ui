package flux

import (
	"testing"

	"github.com/fluxcd/pkg/apis/meta"
	sourcev1 "github.com/fluxcd/source-controller/api/v1"
)

func TestOCIRevisionNamesThePinnedTag(t *testing.T) {
	const d = "sha256:c00cd41ad2bbb64c5e9f720db674405a7dc97a14651b0f50208b7038c662d940"
	tests := []struct {
		ref  *sourcev1.OCIRepositoryRef
		rev  string
		want string
	}{
		{&sourcev1.OCIRepositoryRef{Tag: "1.1.0"}, "1.1.0@" + d, "1.1.0@" + d},
		// source-controller reports only the digest when spec.ref pins one
		{&sourcev1.OCIRepositoryRef{Tag: "1.1.0", Digest: d}, d, "1.1.0@" + d},
		{&sourcev1.OCIRepositoryRef{Digest: d}, d, d},
		{&sourcev1.OCIRepositoryRef{Tag: "1.1.0", Digest: "sha256:other"}, d, d},
	}
	for _, tt := range tests {
		o := &sourcev1.OCIRepository{Spec: sourcev1.OCIRepositorySpec{Reference: tt.ref}, Status: sourcev1.OCIRepositoryStatus{Artifact: &meta.Artifact{Revision: tt.rev}}}
		if got := OCIRevision(o); got != tt.want {
			t.Errorf("OCIRevision(%+v, %s) = %s, want %s", tt.ref, tt.rev, got, tt.want)
		}
	}
}
