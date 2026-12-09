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

func TestOCILabelNamesWhatAnEnvironmentTagHolds(t *testing.T) {
	art := func(md map[string]string) *sourcev1.OCIRepository {
		return &sourcev1.OCIRepository{Status: sourcev1.OCIRepositoryStatus{Artifact: &meta.Artifact{Metadata: md}}}
	}
	tests := []struct {
		o    *sourcev1.OCIRepository
		want string
	}{
		{&sourcev1.OCIRepository{}, ""},
		{art(nil), ""},
		// helm push records the chart version
		{art(map[string]string{"org.opencontainers.image.version": "6.8.0", "org.opencontainers.image.revision": "main@sha1:3ea6de0f398c"}), "6.8.0"},
		// flux push artifact --revision, the commit shortened
		{art(map[string]string{"org.opencontainers.image.revision": "1.1.0@sha1:3ea6de0f398c8396e221362c32a342cb28384c9f"}), "1.1.0@sha1:3ea6de0"},
		{art(map[string]string{"org.opencontainers.image.revision": "main@sha1:3ea6de0f398c8396e221362c32a342cb28384c9f"}), "main@sha1:3ea6de0"},
		{art(map[string]string{"org.opencontainers.image.revision": "v2"}), "v2"},
	}
	for _, tt := range tests {
		if got := OCILabel(tt.o); got != tt.want {
			t.Errorf("OCILabel(%v) = %q, want %q", tt.o.Status.Artifact, got, tt.want)
		}
	}
}
