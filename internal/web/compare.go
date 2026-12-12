package web

import (
	"cmp"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	helmv2 "github.com/fluxcd/helm-controller/api/v2"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/yaml"

	"github.com/jaredpricedev/fluxcd-ui/internal/audit"
	"github.com/jaredpricedev/fluxcd-ui/internal/authz"
	"github.com/jaredpricedev/fluxcd-ui/internal/cluster"
	"github.com/jaredpricedev/fluxcd-ui/internal/flux"
	"github.com/jaredpricedev/fluxcd-ui/internal/promote"
	"github.com/jaredpricedev/fluxcd-ui/internal/store"
)

// compareContext is the number of unchanged lines shown around a change.
const compareContext = 3

// compareEnv is one cluster's copy of the compared object.
type compareEnv struct {
	Object, Commit, Namespace string
	Info                      cluster.Info
	Present                   bool
	Err                       string // why the object could not be read
	State                     flux.State
	Message                   string // status message, when not ready
	// Version and Digest split the revision: "1.4.2@sha256:…" for an
	// OCIRepository, the deployed chart version for a HelmRelease.
	Revision   string
	Version    string
	Digest     string
	Chart      string // HelmReleases
	AppVersion string // HelmReleases
	Updated    time.Time
	IsA, IsB   bool
	// Set when the value differs from cluster A's.
	VersionDiffers, DigestDiffers, StateDiffers, ChartDiffers, AppDiffers bool

	detail flux.Detail
}

// compareField is one line of the side-by-side summary of A and B.
type compareField struct {
	Label   string
	A, B    string
	Mono    bool
	Differs bool
}

// compareImage is one container of a managed workload, in A and in B.
type compareImage struct {
	Workload  string
	Container string
	Init      bool
	A, B      imageSide
	Differs   bool
}

// imageSide is a container's image in one cluster.
type imageSide struct {
	Image   string
	Digests []string
}

// compareValues is the Helm values diff of a HelmRelease between A and B.
type compareValues struct {
	Enabled  bool   // the release content view is on, and this is a HelmRelease
	Allowed  bool   // the user may inspect the release in both clusters
	DeniedIn string // the cluster where inspecting it is refused
	Loaded   bool
	A, B     string // cluster names
	AChart   string
	BChart   string
	ARev     int
	BRev     int
	Diff     []store.DiffLine
	Note     string // why there is nothing to compare (no release, no access to releases)
	Err      error
}

// pairedSources shares pipeline pairing with the release matrix without
// evaluating the live registry or fetching data from a caller-supplied URL.
func (s *Server) pairedSources(r *http.Request) []promote.MatrixRow {
	if s.opts.Release == nil || s.opts.Clusters == nil {
		return nil
	}
	m := promote.BuildMatrix(r.Context(), s.opts.Clusters, false, false)
	s.opts.Release.PairRows(r.Context(), m)
	return slices.DeleteFunc(m.Rows, func(row promote.MatrixRow) bool {
		return !slices.ContainsFunc(row.Cells, func(c promote.Cell) bool { return c.Object != "" })
	})
}

func (p comparePage) CommitProof() string {
	if !p.Paired || p.A == nil || p.B == nil {
		return ""
	}
	if p.A.Commit == "" || p.B.Commit == "" {
		return "Commit match unknown · revision metadata missing"
	}
	if flux.SameCommit(p.A.Commit, p.B.Commit) {
		return "Same commit · environment digests may differ"
	}
	return "Different commits"
}

// workloadPeer maps only declared, environment-qualified targets. Never
// infer a region by stripping arbitrary text from a namespace or app name.
type workloadPeer struct {
	site, region, app, namespace, name, secret string
}

func workloadOf(info cluster.Info, kind, ns, name string) (workloadPeer, bool) {
	var peer workloadPeer
	for _, w := range info.Workloads {
		site, ok := strings.CutPrefix(w.Name, info.Name+"-")
		if !ok || site == "" {
			continue
		}
		p := workloadPeer{site: site, region: w.Region, namespace: ns, name: name, secret: w.SecretRef}
		switch kind {
		case "helmreleases":
			if ns != "cluster-"+w.Name {
				continue
			}
			p.app = name
		case "kustomizations":
			app, ok := strings.CutSuffix(name, "-"+w.Name)
			if !ok || app == "" {
				continue
			}
			p.app = ns + "/" + app
		default:
			return workloadPeer{}, false
		}
		if peer.site != "" {
			return workloadPeer{}, false
		}
		peer = p
	}
	return peer, peer.site != ""
}

func (p workloadPeer) matches(kind string, row flux.Row) bool {
	if kind == "kustomizations" {
		return true
	}
	return row.RemoteTarget != "" && (p.secret == row.Namespace+"/"+row.RemoteTarget || p.secret == row.RemoteTarget)
}

// A Helm values read must authorize and fetch the very same resolved object.
func (e compareEnv) helmRef() store.ObjectRef {
	return store.ObjectRef{Kind: helmv2.HelmReleaseKind, Namespace: e.Namespace, Name: e.Object}
}

type comparePage struct {
	Paired        bool
	WorkloadScope string
	navPage
	Kind      flux.Kind
	Namespace string
	Name      string
	Envs      []compareEnv
	Present   int
	A, B      *compareEnv
	IsHelm    bool
	Fields    []compareField
	Changed   int // differing fields
	ShowSpec  bool
	SpecDiff  []store.DiffLine
	SpecAdds  int
	SpecDels  int
	SpecErr   string
	Values    compareValues
	ShowImgs  bool
	Images    []compareImage
	ImagesErr string
	Err       string
}

// handleCompare compares one object across the clusters of the
// multi-cluster manager: a summary of every cluster running it, and a
// side-by-side diff of two of them (?a= and ?b=). With ?part=values it serves
// the Helm values diff of a HelmRelease, to users allowed to inspect it.
func (s *Server) handleCompare(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if q.Get("kind") == "" && q.Get("ns") == "" && q.Get("name") == "" {
		s.handleComparePicker(w, r)
		return
	}
	k, ok := flux.KindByID(q.Get("kind"))
	ns, name := strings.TrimSpace(q.Get("ns")), strings.TrimSpace(q.Get("name"))
	if !ok || ns == "" || name == "" {
		http.Error(w, "kind, ns and name are required", http.StatusBadRequest)
		return
	}
	p := comparePage{navPage: s.buildNav(r, "compare"), Kind: k, Namespace: ns, Name: name, IsHelm: k.ID == "helmreleases"}
	mgr := s.opts.Clusters
	if mgr == nil {
		p.Err = "Comparing environments needs several clusters (--clusters-config or --contexts)."
		s.render(w, http.StatusOK, "compare-page", p)
		return
	}

	objects := map[string]string{}
	if k.ID == "ocirepositories" {
		for _, row := range s.pairedSources(r) {
			if row.Namespace != ns || (row.Name != name && !slices.ContainsFunc(row.Cells, func(c promote.Cell) bool { return c.Object == name })) {
				continue
			}
			if p.Paired { // A backup shared by multiple pipelines is ambiguous.
				clear(objects)
				p.Paired = false
				break
			}
			p.Paired = true
			for _, cell := range row.Cells {
				if cell.Present {
					objects[cell.Cluster] = row.ObjectName(cell)
				}
			}
		}
	}
	infos := mgr.Clusters()
	// First find the requested object. Only fill a missing exact match
	// from the same configured site, app and region.
	var origin workloadPeer
	for _, info := range infos {
		if peer, ok := workloadOf(info, k.ID, ns, name); ok {
			e := s.compareEnvOf(r, mgr, info, k, ns, name)
			if !e.Present || !peer.matches(k.ID, e.detail.Row) {
				continue
			}
			if origin.site != "" {
				origin = workloadPeer{}
				break
			}
			origin = peer
		}
	}
	for _, info := range infos {
		object := cmp.Or(objects[info.Name], name)
		e := s.compareEnvOf(r, mgr, info, k, ns, object)
		if origin.site != "" && !e.Present && e.Err == "" {
			altNS, altName := ns, name
			target := info.Name + "-" + origin.site
			if p.IsHelm {
				altNS = "cluster-" + target
			} else {
				altName = strings.TrimPrefix(origin.app, ns+"/") + "-" + target
			}
			peer, ok := workloadOf(info, k.ID, altNS, altName)
			if ok && peer.region == origin.region && peer.app == origin.app && peer.site == origin.site {
				alt := s.compareEnvOf(r, mgr, info, k, altNS, altName)
				if alt.Present && peer.matches(k.ID, alt.detail.Row) {
					e = alt
					p.WorkloadScope = origin.site
				}
			}
		}
		if p.Paired && e.Present {
			if cl, ok := mgr.Get(info.Name); ok {
				if src, err := cl.Store.OCIRepo(r.Context(), ns, object); err == nil && src.Digest == e.Digest {
					e.Commit = src.RevisionMeta
				}
			}
		}
		p.Envs = append(p.Envs, e)
	}
	present := make([]int, 0, len(p.Envs))
	for i := range p.Envs {
		if p.Envs[i].Present {
			present = append(present, i)
		}
	}
	p.Present = len(present)
	if ai, bi, ok := pickCompared(p.Envs, present, q.Get("a"), q.Get("b")); ok {
		p.A, p.B = &p.Envs[ai], &p.Envs[bi]
		p.A.IsA, p.B.IsB = true, true
	}

	if q.Get("part") == "values" {
		s.handleCompareValues(w, r, p)
		return
	}

	markDifferences(&p)
	if p.A != nil && p.B != nil {
		p.Fields, p.Changed = compareFields(p.A, p.B)
		if p.ShowSpec = s.opts.YAMLView; p.ShowSpec { // the spec is what the YAML view shows
			s.compareSpecs(r, &p)
		}
		if p.ShowImgs = p.A.detail.HasInventory; p.ShowImgs {
			s.compareImages(r, &p)
		}
		if p.Values.Enabled = s.opts.ReleaseContent && p.IsHelm; p.Values.Enabled {
			p.Values.A, p.Values.B = p.A.Info.Name, p.B.Info.Name
			p.Values.Allowed = true
			for _, e := range []*compareEnv{p.A, p.B} {
				if !s.allowedCtx(authz.WithClusterTier(r.Context(), e.Info.Tier), r, authz.VerbInspect, e.helmRef()) {
					p.Values.Allowed, p.Values.DeniedIn = false, e.Info.Name
					break
				}
			}
		}
	}
	s.render(w, http.StatusOK, "compare-page", p)
}

// compareEnvOf reads the object in one cluster.
func (s *Server) compareEnvOf(r *http.Request, mgr *cluster.Manager, info cluster.Info, k flux.Kind, ns, name string) compareEnv {
	e := compareEnv{Info: info, Object: name, Namespace: ns}
	cl, ok := mgr.Get(info.Name)
	switch {
	case !ok || cl.Store == nil:
		e.Err = "not connected"
		return e
	case !cl.Store.State(k.ID).Installed:
		e.Err = k.GVK.Kind + " not installed"
		return e
	case !cl.Store.State(k.ID).Synced:
		e.Err = "not synced yet"
		return e
	}
	d, err := cl.Store.Get(r.Context(), k, ns, name)
	switch {
	case apierrors.IsNotFound(err):
		return e
	case err != nil:
		s.log.Warn("comparing: getting object", "cluster", info.Name, "kind", k.ID, "namespace", ns, "name", name, "err", err)
		e.Err = "could not be read"
		return e
	}
	e.Present, e.detail = true, d
	e.State, e.Revision, e.Updated = d.Status.State, d.Revision, d.Updated
	if d.Status.State != flux.StateReady {
		e.Message = d.Status.Message
	}
	e.Version, e.Digest = splitRevision(d.Revision)
	if k.ID == "helmreleases" {
		if len(d.Cells) > 0 {
			e.Chart = d.Cells[0].Text
		}
		if len(d.Cells) > 2 {
			e.AppVersion = d.Cells[2].Text
		}
	}
	return e
}

// splitRevision splits a Flux revision into a version and a digest:
// "1.4.2@sha256:…", "main@sha1:…", "1.4.2+abc".
func splitRevision(rev string) (version, digest string) {
	rev = strings.TrimSpace(rev)
	if v, d, ok := strings.Cut(rev, "@"); ok {
		return v, d
	}
	if v, d, ok := strings.Cut(rev, "+"); ok {
		return v, d
	}
	if strings.HasPrefix(rev, "sha256:") || strings.HasPrefix(rev, "sha1:") {
		return "", rev
	}
	return rev, ""
}

// pickCompared chooses the two clusters to compare, by index into envs:
// those asked for, when the object exists there, else adjacent clusters in
// promotion order, preferring the first pair running different revisions.
func pickCompared(envs []compareEnv, present []int, a, b string) (int, int, bool) {
	if len(present) < 2 {
		return 0, 0, false
	}
	find := func(name string) int {
		for _, i := range present {
			if name != "" && envs[i].Info.Name == name {
				return i
			}
		}
		return -1
	}
	ai, bi := find(a), find(b)
	if ai == bi {
		bi = -1
	}
	pos := func(i int) int { return slices.Index(present, i) }
	switch {
	case ai >= 0 && bi >= 0:
	case ai >= 0: // the next cluster down the pipeline, or the one before the last
		if p := pos(ai); p+1 < len(present) {
			bi = present[p+1]
		} else {
			bi = present[p-1]
		}
	case bi >= 0:
		if p := pos(bi); p > 0 {
			ai = present[p-1]
		} else {
			ai = present[p+1]
		}
	default:
		ai, bi = present[0], present[1]
		for j := 0; j+1 < len(present); j++ {
			if envs[present[j]].Revision != envs[present[j+1]].Revision {
				ai, bi = present[j], present[j+1]
				break
			}
		}
	}
	return ai, bi, true
}

// markDifferences flags the summary values that differ from cluster A's
// (or, without A, from the first cluster running the object).
func markDifferences(p *comparePage) {
	base := p.A
	if base == nil {
		for i := range p.Envs {
			if p.Envs[i].Present {
				base = &p.Envs[i]
				break
			}
		}
	}
	if base == nil {
		return
	}
	for i := range p.Envs {
		e := &p.Envs[i]
		if !e.Present || e == base {
			continue
		}
		e.VersionDiffers = e.Version != base.Version
		e.DigestDiffers = e.Digest != base.Digest
		e.StateDiffers = e.State != base.State
		e.ChartDiffers = e.Chart != base.Chart
		e.AppDiffers = e.AppVersion != base.AppVersion
	}
}

// compareFields lines up the state and the described fields of A and B.
func compareFields(a, b *compareEnv) ([]compareField, int) {
	fields := []compareField{
		{Label: "State", A: string(a.State), B: string(b.State)},
		{Label: "Status", A: a.detail.Status.Reason, B: b.detail.Status.Reason},
	}
	// The described fields name the revision ("Revision", "Deployed chart",
	// "Last applied revision"); kinds that do not get it here.
	if !slices.ContainsFunc(a.detail.Fields, func(f flux.Field) bool { return f.Mono && f.Value == a.Revision }) {
		fields = append(fields, compareField{Label: "Revision", A: a.Revision, B: b.Revision, Mono: true})
	}
	type value struct {
		v    string
		mono bool
	}
	collect := func(d flux.Detail) (map[string]value, []string) {
		m := map[string]value{}
		var order []string
		for _, f := range d.Fields {
			if !f.Time.IsZero() { // relative times always differ
				continue
			}
			if _, dup := m[f.Label]; !dup {
				order = append(order, f.Label)
			}
			m[f.Label] = value{f.Value, f.Mono}
		}
		return m, order
	}
	am, order := collect(a.detail)
	bm, border := collect(b.detail)
	for _, l := range border {
		if _, ok := am[l]; !ok {
			order = append(order, l)
		}
	}
	for _, l := range order {
		av, bv := am[l], bm[l]
		fields = append(fields, compareField{Label: l, A: av.v, B: bv.v, Mono: av.mono || bv.mono})
	}
	changed := 0
	out := fields[:0]
	for _, f := range fields {
		if f.A == "" && f.B == "" {
			continue
		}
		if f.Differs = f.A != f.B; f.Differs {
			changed++
		}
		out = append(out, f)
	}
	return out, changed
}

// compareSpecs diffs the objects' YAML, without their status and the
// metadata that differs between any two copies.
func (s *Server) compareSpecs(r *http.Request, p *comparePage) {
	var texts [2]string
	for i, e := range []*compareEnv{p.A, p.B} {
		cl, ok := s.opts.Clusters.Get(e.Info.Name)
		if !ok || cl.Store == nil {
			p.SpecErr = e.Info.Name + " is not connected"
			return
		}
		y, err := cl.Store.ObjectYAML(r.Context(), p.Kind, e.Namespace, e.Object)
		if err == nil {
			y, err = cleanSpecYAML(y)
		}
		if err != nil {
			s.log.Warn("comparing: encoding object", "cluster", e.Info.Name, "kind", p.Kind.ID, "namespace", e.Namespace, "name", e.Object, "err", err)
			p.SpecErr = "Could not read the " + p.Kind.GVK.Kind + " in " + e.Info.Name + "."
			return
		}
		texts[i] = y
	}
	p.SpecDiff = store.UnifiedLineDiff(texts[0], texts[1], compareContext)
	p.SpecAdds, p.SpecDels = countChanges(p.SpecDiff)
}

// noisyMetadata are the metadata fields that differ between two copies of
// an object without saying anything about how it is configured.
var noisyMetadata = []string{"managedFields", "resourceVersion", "uid", "generation", "creationTimestamp", "ownerReferences", "selfLink", "deletionGracePeriodSeconds"}

// cleanSpecYAML drops an object's status and noisy metadata, and the
// annotations recording reconciliation requests.
func cleanSpecYAML(y string) (string, error) {
	var obj map[string]any
	if err := yaml.Unmarshal([]byte(y), &obj); err != nil {
		return "", err
	}
	delete(obj, "status")
	if md, ok := obj["metadata"].(map[string]any); ok {
		for _, f := range noisyMetadata {
			delete(md, f)
		}
		if ann, ok := md["annotations"].(map[string]any); ok {
			for key := range ann {
				if strings.HasPrefix(key, "reconcile.fluxcd.io/") || key == "kubectl.kubernetes.io/last-applied-configuration" {
					delete(ann, key)
				}
			}
			if len(ann) == 0 {
				delete(md, "annotations")
			}
		}
	}
	out, err := yaml.Marshal(obj)
	if err != nil {
		return "", err
	}
	return string(out), nil
}

func countChanges(lines []store.DiffLine) (adds, dels int) {
	for _, l := range lines {
		switch l.Kind {
		case "add":
			adds++
		case "del":
			dels++
		}
	}
	return adds, dels
}

// compareImages lines up the container images of the workloads A and B manage.
func (s *Server) compareImages(r *http.Request, p *comparePage) {
	type key struct{ workload, container string }
	rows := map[key]*compareImage{}
	var order []key
	for side, e := range []*compareEnv{p.A, p.B} {
		cl, ok := s.opts.Clusters.Get(e.Info.Name)
		if !ok || cl.Store == nil {
			continue
		}
		imgs, err := cl.Store.WorkloadImages(r.Context(), p.Kind, e.Namespace, e.Object)
		if err != nil {
			s.log.Warn("comparing: reading workload images", "cluster", e.Info.Name, "kind", p.Kind.ID, "namespace", e.Namespace, "name", e.Object, "err", err)
			p.ImagesErr = "Could not read the workloads in " + e.Info.Name + "."
			continue
		}
		for _, img := range imgs {
			kk := key{img.Workload, img.Container}
			row, ok := rows[kk]
			if !ok {
				row = &compareImage{Workload: img.Workload, Container: img.Container, Init: img.Init}
				rows[kk] = row
				order = append(order, kk)
			}
			if side == 0 {
				row.A = imageSide{img.Image, img.Digests}
			} else {
				row.B = imageSide{img.Image, img.Digests}
			}
		}
	}
	slices.SortStableFunc(order, func(a, b key) int {
		if c := strings.Compare(a.workload, b.workload); c != 0 {
			return c
		}
		return strings.Compare(a.container, b.container)
	})
	for _, kk := range order {
		row := rows[kk]
		row.Differs = row.A.Image != row.B.Image ||
			(len(row.A.Digests) > 0 && len(row.B.Digests) > 0 && !slices.Equal(row.A.Digests, row.B.Digests))
		p.Images = append(p.Images, *row)
	}
}

// handleCompareValues serves the diff of the values Flux passed to Helm in
// clusters A and B. Values may hold credentials: like the release view, it
// needs the inspect verb on the HelmRelease in each cluster's tier, and every
// read is audited.
func (s *Server) handleCompareValues(w http.ResponseWriter, r *http.Request, p comparePage) {
	if !s.opts.ReleaseContent || !p.IsHelm {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Cache-Control", "no-store") // neither the browser nor a proxy may keep the values
	v := compareValues{Enabled: true}
	if p.A == nil || p.B == nil {
		v.Err = errors.New("the HelmRelease must exist in two clusters to compare its values")
		s.render(w, http.StatusBadRequest, "compare-values", v)
		return
	}
	v.A, v.B = p.A.Info.Name, p.B.Info.Name
	id := s.identity(r)
	if s.requireUserHeader(id) {
		v.Err = errors.New("not authenticated: the " + s.opts.UserHeader + " header is missing")
		s.render(w, http.StatusUnauthorized, "compare-values", v)
		return
	}
	for _, e := range []*compareEnv{p.A, p.B} {
		ref := e.helmRef()
		ctx := authz.WithClusterTier(r.Context(), e.Info.Tier)
		if err := s.authorize(ctx, id, authz.VerbInspect, ref); err != nil {
			s.log.Warn("reading Helm values refused", "cluster", e.Info.Name, "namespace", ref.Namespace, "name", ref.Name, "user", id.User, "err", err)
			s.recordAudit(r, e.Info.Name, "inspect", ref.String(), "", audit.StatusDenied, err)
			v.Err = fmt.Errorf("in %s: %w", e.Info.Name, err)
			s.render(w, actionErrorStatus(err), "compare-values", v)
			return
		}
	}

	var values [2]string
	for i, e := range []*compareEnv{p.A, p.B} {
		cl, ok := s.opts.Clusters.Get(e.Info.Name)
		if !ok || cl.Store == nil {
			v.Err = errors.New(e.Info.Name + " is not connected")
			s.render(w, http.StatusOK, "compare-values", v)
			return
		}
		ref := e.helmRef()
		ctx := authz.WithClusterTier(r.Context(), e.Info.Tier)
		c, err := cl.Store.HelmReleaseContent(ctx, ref.Namespace, ref.Name)
		if err != nil {
			if errors.Is(err, store.ErrNoRelease) || errors.Is(err, store.ErrReleaseContentUnavailable) {
				v.Note = "In " + e.Info.Name + ": " + err.Error() + "."
			} else {
				s.log.Warn("reading Helm release", "cluster", e.Info.Name, "namespace", ref.Namespace, "name", ref.Name, "err", err)
				v.Err = fmt.Errorf("in %s: %w", e.Info.Name, err)
			}
			s.render(w, http.StatusOK, "compare-values", v)
			return
		}
		s.log.Info("Helm release read", "cluster", e.Info.Name, "namespace", ref.Namespace, "name", ref.Name, "user", id.User)
		s.recordAudit(r, e.Info.Name, "inspect", ref.String(), "compared Helm release values ("+v.A+" ↔ "+v.B+")", audit.StatusOK, nil)
		values[i], _ = truncate(c.Values, maxReleaseView)
		if i == 0 {
			v.AChart, v.ARev = c.Chart, c.Revision
		} else {
			v.BChart, v.BRev = c.Chart, c.Revision
		}
	}
	v.Loaded = true
	v.Diff = store.UnifiedLineDiff(values[0], values[1], compareContext)
	s.render(w, http.StatusOK, "compare-values", v)
}

// comparable is an object that runs in several clusters.
type comparable struct {
	KindID, Kind, Namespace, Name string
	Clusters                      []string
	Versions                      []string
	Differs                       bool
}

type comparePickerPage struct {
	navPage
	Objects []comparable
}

// handleComparePicker lists the objects that run in more than one cluster,
// for /compare without an object.
func (s *Server) handleComparePicker(w http.ResponseWriter, r *http.Request) {
	p := comparePickerPage{navPage: s.buildNav(r, "compare")}
	byKey := map[string]*comparable{}
	var order []string
	for _, src := range s.fleetSources() {
		if src.Backend == nil {
			continue
		}
		for _, id := range []string{"helmreleases", "kustomizations", "ocirepositories"} {
			k, _ := flux.KindByID(id)
			if st := src.Backend.State(id); !st.Installed || !st.Synced {
				continue
			}
			rows, err := src.Backend.List(r.Context(), k)
			if err != nil {
				continue
			}
			for _, row := range rows {
				key := id + "/" + row.Namespace + "/" + row.Name
				if peer, ok := workloadOf(src.Info, id, row.Namespace, row.Name); ok && peer.matches(id, row) {
					key = "site/" + id + "/" + peer.site + "/" + peer.region + "/" + peer.app
				}
				c := byKey[key]
				if c == nil {
					c = &comparable{KindID: id, Kind: k.GVK.Kind, Namespace: row.Namespace, Name: row.Name}
					byKey[key] = c
					order = append(order, key)
				}
				c.Clusters = append(c.Clusters, src.Info.Name)
				v := versionLabel(row.Revision)
				if !slices.Contains(c.Versions, v) {
					c.Versions = append(c.Versions, v)
				}
			}
		}
	}
	for _, row := range s.pairedSources(r) {
		c := byKey[row.Key]
		if c == nil {
			continue
		}
		for _, cell := range row.Cells {
			if !cell.Present || cell.Object == "" || slices.Contains(c.Clusters, cell.Cluster) {
				continue
			}
			c.Clusters = append(c.Clusters, cell.Cluster)
			v := versionLabel(cell.Revision)
			if !slices.Contains(c.Versions, v) {
				c.Versions = append(c.Versions, v)
			}
		}
	}
	for _, key := range order {
		if c := byKey[key]; len(c.Clusters) > 1 {
			c.Differs = len(c.Versions) > 1
			p.Objects = append(p.Objects, *c)
		}
	}
	slices.SortStableFunc(p.Objects, func(a, b comparable) int {
		return cmp.Or(boolRank(!a.Differs, !b.Differs), cmp.Compare(a.Name, b.Name), cmp.Compare(a.KindID, b.KindID))
	})
	s.render(w, http.StatusOK, "compare-picker", p)
}
