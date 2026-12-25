package model

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/store"
)

// MaxBundle is the most bytes a bundle may have, as many as a request of the API.
const MaxBundle = 32 << 20

// Options are what the models work with.
type Options struct {
	Store store.Store
	Log   *slog.Logger
	// Now is the clock of the server.
	Now func() time.Time
	// Workers is how many goroutines score at once.
	Workers int
	// MaxBundle is the most bytes a new bundle may have.
	MaxBundle int
}

// Pipeline is what the models know about a pipeline. It is a copy that a new config
// does not change.
type Pipeline struct {
	Name string
	// KeyType is the type of the entities the key names, and Label the label they
	// may have; an empty Label means there is no truth about them.
	KeyType, Label string
	SchemaHash     string
	// Features are the names of the places of the vector.
	Features []string
	Model    config.Model
}

// Describe takes from a pipeline of a config what its models need.
func Describe(file *config.Pipeline, schemaHash string, features []string) Pipeline {
	return Pipeline{
		Name: file.Name, KeyType: file.KeyType(), Label: file.Label, SchemaHash: schemaHash, Features: features, Model: file.Model,
	}
}

// Set is what a pipeline scores by. It never changes: another one takes its place.
// Everybody may look at a set for as long as they like, but the workers of the loop
// score only by the one in force: the external models of an old one are let go of.
type Set struct {
	Pipeline Pipeline
	// Members are the champion, when there is one, and the challengers from the
	// one registered first on.
	Members []Member
	// Previous is the champion before this one, or empty.
	Previous string
	// LastTrain is nil until the first pass of training.
	LastTrain *LastTrain
}

// Member is a version that scores the events of a pipeline.
type Member struct {
	Version string
	Algo    string
	Role    string
	// Failure is why the version is not asked at all, FailureSchema or
	// failureError, or empty.
	Failure string
	// LoadError is why the version has no scorer, or empty.
	LoadError string
	scorer    *scorer
}

// Scored is what a version said about a vector: the scores, or the kind of its
// failure and no scores.
type Scored struct {
	Result
	Failure string
}

// Score scores a vector, or tells why there is no score. Any number of goroutines may
// call it at once.
func (m *Member) Score(ctx context.Context, x []float64) Scored {
	if m.Failure != "" {
		return Scored{Failure: m.Failure}
	}
	result, err := m.scorer.Score(ctx, x)
	if err != nil {
		return Scored{Failure: failureOf(err)}
	}
	return Scored{Result: result}
}

// Typical returns what was usual in the training of the version, for every feature
// in the order of the vector. It is nil when the bundle does not say.
func (m *Member) Typical() []Range {
	if m.scorer == nil {
		return nil
	}
	return m.scorer.typical
}

// loaded is what came out of the loading of a version: a scorer, or why there is
// none.
type loaded struct {
	scorer *scorer
	reason string
}

// newSet derives what a pipeline scores by: every version active names is in it. One
// that from has nothing about is a mistake in the code, and then the version has a
// failure everybody can see.
func newSet(p Pipeline, r *Registry, from map[string]loaded) *Set {
	set := &Set{Pipeline: p, Previous: r.Previous, LastTrain: r.LastTrain}
	for _, name := range active(&p, r) {
		one, ok := from[name]
		if !ok {
			one = loaded{reason: "nobody has loaded the version"}
		}
		v := r.find(name)
		member := Member{Version: name, Algo: v.Algo, Role: v.Role, LoadError: one.reason, scorer: one.scorer}
		switch {
		case v.SchemaHash != p.SchemaHash:
			// The scorer stays in memory: the features may come back.
			member.Failure = FailureSchema
		case one.scorer == nil:
			member.Failure = failureError
		}
		set.Members = append(set.Members, member)
	}
	return set
}

// active returns the versions a pipeline scores by. When a new config lets fewer
// challengers in, these are the newest of them; the others go to the archive with
// the next registration.
func active(p *Pipeline, r *Registry) []string {
	if p.Model.Algo == config.AlgoNone {
		return nil
	}
	challengers := r.inRole(RoleChallenger)
	challengers = challengers[max(0, len(challengers)-p.Model.MaxChallengers):]
	return append(r.inRole(RoleChampion), challengers...)
}

// scorers returns what is loaded now.
func (s *Set) scorers() map[string]loaded {
	from := make(map[string]loaded, len(s.Members))
	for i := range s.Members {
		from[s.Members[i].Version] = loaded{scorer: s.Members[i].scorer, reason: s.Members[i].LoadError}
	}
	return from
}

// uses tells whether a member of the set calls the service through the client.
func (s *Set) uses(client *http.Client) bool {
	for i := range s.Members {
		if s.Members[i].scorer.client() == client {
			return true
		}
	}
	return false
}

// client returns the client of an external model, or nil.
func (s *scorer) client() *http.Client {
	if s != nil {
		if external, ok := s.Scorer.(*remote); ok {
			return external.client
		}
	}
	return nil
}

// close lets the connections of an external model go.
func (s *scorer) close() {
	if client := s.client(); client != nil {
		client.CloseIdleConnections()
	}
}

// Models are the models of one pipeline: its registry, its reservoir and the set it
// scores by. Set, Check, Candidate, Leaver and Prepare may be called by anybody;
// everything else belongs to the processing loop. Two of the calls that lead to a new set,
// from Check, Candidate, Leaver or Prepare to the change in the loop, must not overlap.
type Models struct {
	options Options
	set     atomic.Pointer[Set]

	registry  *Registry
	reservoir reservoir
	// The flags tell that the counters in memory are ahead of the batch.
	registryChanged, countsChanged bool
}

// Open reads what the storage has about the models of a pipeline and loads the
// versions it scores by. A version that does not load stays in the registry with the
// reason. An error means the storage has failed or a value of it is wrong.
func Open(ctx context.Context, options Options, p Pipeline) (*Models, error) {
	m := &Models{options: options}
	m.set.Store(&Set{})
	var err error
	if m.reservoir.counts, err = readCounts(ctx, options.Store, p.Name); err != nil {
		return nil, err
	}
	if m.registry, err = ReadRegistry(ctx, options.Store, p.Name); err != nil {
		return nil, err
	}
	prepared, err := m.Prepare(ctx, p)
	if err != nil {
		return nil, err
	}
	m.Follow(prepared)
	return m, nil
}

// Set returns what the pipeline scores by now.
func (m *Models) Set() *Set {
	return m.set.Load()
}

// swap puts another set in the place of the one in force and closes the connections
// nobody uses any more.
func (m *Models) swap(next *Set) {
	old := m.set.Swap(next)
	for i := range old.Members {
		if built := old.Members[i].scorer; !next.uses(built.client()) {
			built.close()
		}
	}
}

// Close lets go of everything the models hold in memory and of the connections of
// the external ones.
func (m *Models) Close() {
	m.swap(&Set{Pipeline: m.Set().Pipeline})
}

// Prepared is what the models of a pipeline need to work by another description of
// it.
type Prepared struct {
	pipeline Pipeline
	from     map[string]loaded
}

// Prepare loads what a new description of the pipeline lacks and changes nothing.
// store.ErrGet in the error tells that the storage has failed.
func (m *Models) Prepare(ctx context.Context, next Pipeline) (*Prepared, error) {
	// The roles in the storage are the ones in memory: both change by one task of
	// the loop, and none is under way.
	registry, err := ReadRegistry(ctx, m.options.Store, next.Name)
	if err != nil {
		return nil, err
	}
	prepared := &Prepared{pipeline: next, from: make(map[string]loaded)}
	have := m.Set().scorers()
	for _, name := range active(&next, registry) {
		if one := have[name].scorer; one != nil {
			prepared.from[name] = loaded{scorer: one.withTimeout(next.Model.Remote.Timeout)}
			continue
		}
		if prepared.from[name], err = m.fetch(ctx, &next, registry.find(name)); err != nil {
			return nil, err
		}
	}
	return prepared, nil
}

// fetch gives an active version its scorer, or the reason why it has none: a bundle that
// is not fit stops neither the pipeline nor a change of the roles. An error means the
// storage has failed or ctx is done.
func (m *Models) fetch(ctx context.Context, p *Pipeline, v *Version) (loaded, error) {
	built, err := m.load(ctx, p, v, false)
	switch {
	case ctx.Err() != nil:
		built.close()
		return loaded{}, ctx.Err()
	case errors.Is(err, store.ErrGet):
		return loaded{}, err
	case err != nil:
		m.options.Log.LogAttrs(ctx, slog.LevelWarn, "a model is not loaded",
			slog.String("pipeline", p.Name), slog.String("version", v.Version), slog.String("error", err.Error()))
		return loaded{reason: err.Error()}, nil
	}
	return loaded{scorer: built}, nil
}

// withTimeout returns the scorer with another budget of a call. Only an external
// model has one.
func (s *scorer) withTimeout(timeout time.Duration) *scorer {
	external, ok := s.Scorer.(*remote)
	if !ok || external.timeout == timeout {
		return s
	}
	return &scorer{Scorer: external.withTimeout(timeout), typical: s.typical}
}

// Follow puts the new description of the pipeline in force. The reservoir goes on
// or starts anew with the next decision.
func (m *Models) Follow(prepared *Prepared) {
	m.swap(newSet(prepared.pipeline, m.registry, prepared.from))
}

// load reads the bundle of a version from the storage and checks it again: this
// build of the engine must give the scores of the one that accepted it. An external
// model is called only when calls is true.
func (m *Models) load(ctx context.Context, p *Pipeline, v *Version, calls bool) (*scorer, error) {
	key := bundleKey(p.Name, v.Version)
	data, found, err := m.options.Store.Get(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w: %w", key, store.ErrGet, err)
	}
	if !found {
		return nil, errors.New("the storage has no bundle of the version")
	}
	b, err := parseBundle(data, 0)
	if err != nil {
		return nil, err
	}
	if b.manifest.Version != v.Version || b.manifest.Algo != v.Algo || b.manifest.SchemaHash != v.SchemaHash {
		return nil, errors.New("the bundle is not the one the registry tells about")
	}
	return m.scorerOf(ctx, b, p, calls)
}

// scorerOf makes the last two steps of the check.
func (m *Models) scorerOf(ctx context.Context, b *bundle, p *Pipeline, calls bool) (*scorer, error) {
	built, err := b.build(p.Model.Remote.Timeout, m.options.Workers)
	if err != nil {
		return nil, err
	}
	if b.manifest.Algo == config.AlgoRemote && !calls {
		return built, nil
	}
	if err := b.selfcheck(ctx, built); err != nil {
		built.close()
		return nil, err
	}
	return built, nil
}

// Candidate is a version that is ready for another role: it has passed the check of its
// bundle, or it goes to the archive and needs none. A candidate that does not get the
// role is closed.
type Candidate struct {
	Version string

	algo       string
	schemaHash string
	// data are the bytes of a new bundle, nil when the storage has them.
	data   []byte
	scorer *scorer
	// borrowed tells that the scorer is at work already.
	borrowed bool
	// others are the versions that begin to score when this one changes its role.
	others map[string]loaded
}

// Close lets go of what a candidate holds. It is not for a candidate whose change
// is installed.
func (c *Candidate) Close() {
	if !c.borrowed {
		c.scorer.close()
	}
	for _, one := range c.others {
		one.scorer.close()
	}
}

// Check examines a new bundle, by the steps format, schema, structure and selfcheck.
// The error names the step and the place. Nothing is changed.
func (m *Models) Check(ctx context.Context, data []byte) (*Candidate, error) {
	p := &m.Set().Pipeline
	registry, err := ReadRegistry(ctx, m.options.Store, p.Name)
	if err != nil {
		return nil, err
	}
	b, err := parseBundle(data, m.options.MaxBundle)
	if err != nil {
		return nil, err
	}
	if err := b.fits(p, registry.has); err != nil {
		return nil, err
	}
	built, err := m.scorerOf(ctx, b, p, true)
	if err != nil {
		return nil, err
	}
	return &Candidate{
		Version: b.manifest.Version, algo: b.manifest.Algo, schemaHash: b.manifest.SchemaHash, data: data, scorer: built,
	}, nil
}

// Candidate gets a version of the registry ready to become the champion. One that is
// not loaded goes through the check again, an external one with calls.
func (m *Models) Candidate(ctx context.Context, version string) (*Candidate, error) {
	set := m.Set()
	registry, err := ReadRegistry(ctx, m.options.Store, set.Pipeline.Name)
	if err != nil {
		return nil, err
	}
	// The loop will ask the same again. Here it tells who scores after the promotion,
	// and saves the loading of a version that cannot be promoted.
	if _, refused := registry.promote(version, set.Pipeline.SchemaHash, &set.Pipeline.Model, m.now()); refused != nil {
		return nil, refused
	}
	v := registry.find(version)
	candidate := &Candidate{Version: version, algo: v.Algo, schemaHash: v.SchemaHash}
	if candidate.scorer = set.scorers()[version].scorer; candidate.scorer != nil {
		candidate.borrowed = true
	} else if candidate.scorer, err = m.load(ctx, &set.Pipeline, v, true); err != nil {
		return nil, err
	}
	return m.withOthers(ctx, candidate, registry)
}

// Leaver gets a challenger ready for the archive. An error is a refusal, or it tells that
// the storage has failed.
func (m *Models) Leaver(ctx context.Context, version string) (*Candidate, error) {
	p := &m.Set().Pipeline
	registry, err := ReadRegistry(ctx, m.options.Store, p.Name)
	if err != nil {
		return nil, err
	}
	if _, refused := registry.retire(version, &p.Model, m.now()); refused != nil {
		return nil, refused
	}
	return m.withOthers(ctx, &Candidate{Version: version}, registry)
}

// withOthers loads what a pipeline will score by with the registry next, and does not have
// now. A config that lets fewer challengers in leaves the older ones out of the set, and
// one of them has its turn when a newer one gets another role.
func (m *Models) withOthers(ctx context.Context, candidate *Candidate, next *Registry) (*Candidate, error) {
	set := m.Set()
	have := set.scorers()
	candidate.others = make(map[string]loaded)
	for _, name := range active(&set.Pipeline, next) {
		if _, ok := have[name]; ok || name == candidate.Version {
			continue
		}
		one, err := m.fetch(ctx, &set.Pipeline, next.find(name))
		if err != nil {
			candidate.Close()
			return nil, err
		}
		candidate.others[name] = one
	}
	return candidate, nil
}

// now is the clock with the precision of the registry.
func (m *Models) now() time.Time {
	return m.options.Now().UTC().Truncate(time.Millisecond)
}

// Change is a change of the registry whose operations are in a batch. It comes into
// force by Install, when the storage has the batch for good.
type Change struct {
	models    *Models
	registry  *Registry
	set       *Set
	candidate *Candidate
}

// Install puts the change in force: from the next batch on the pipeline scores by the
// new set.
func (c *Change) Install() {
	c.tellRoles()
	c.models.registry, c.models.registryChanged = c.registry, false
	c.models.swap(c.set)
	if c.candidate != nil && !c.set.uses(c.candidate.scorer.client()) {
		// The version went to the archive at once, or the pipeline uses no models.
		c.candidate.scorer.close()
	}
}

// tellRoles puts the versions with a new role into the log.
func (c *Change) tellRoles() {
	for i := range c.registry.Versions {
		v := &c.registry.Versions[i]
		if old := c.models.registry.find(v.Version); old != nil && old.Role == v.Role {
			continue
		}
		c.models.options.Log.Info("a model has a new role", slog.String("pipeline", c.set.Pipeline.Name),
			slog.String("version", v.Version), slog.String("algo", v.Algo), slog.String("role", v.Role))
	}
}

// change puts the operations of a change into writes.
func (m *Models) change(writes *store.Batch, next *Registry, candidate *Candidate, evicted []string) (*Change, error) {
	set := m.Set()
	from := set.scorers()
	if candidate != nil {
		if candidate.scorer != nil {
			from[candidate.Version] = loaded{scorer: candidate.scorer}
		}
		maps.Copy(from, candidate.others)
		if candidate.data != nil {
			writes.Put(bundleKey(set.Pipeline.Name, candidate.Version), candidate.data)
		}
	}
	for _, version := range evicted {
		writes.Delete(bundleKey(set.Pipeline.Name, version))
	}
	if err := putRegistry(writes, set.Pipeline.Name, next); err != nil {
		return nil, err
	}
	return &Change{models: m, registry: next, set: newSet(set.Pipeline, next, from), candidate: candidate}, nil
}

func putRegistry(writes *store.Batch, pipeline string, r *Registry) error {
	key := registryKey(pipeline)
	encoded, err := encodeRegistry(pipeline, r)
	if err != nil {
		return fmt.Errorf("encode %s: %w", key, err)
	}
	writes.Put(key, encoded)
	return nil
}

// register puts a candidate into a registry. The features may have changed since the
// check.
func (m *Models) register(next *Registry, candidate *Candidate) (evicted []string, refused error) {
	p := &m.Set().Pipeline
	if candidate.schemaHash != p.SchemaHash {
		return nil, errOtherSchema
	}
	return next.register(Version{Version: candidate.Version, Algo: candidate.algo, SchemaHash: candidate.schemaHash}, &p.Model, m.now())
}

// Register puts into writes what gives a new version its role. An error is a refusal:
// nothing is changed.
func (m *Models) Register(writes *store.Batch, candidate *Candidate) (*Change, error) {
	next := m.registry.clone()
	evicted, refused := m.register(next, candidate)
	if refused != nil {
		return nil, refused
	}
	return m.change(writes, next, candidate, evicted)
}

// Promote puts into writes what makes a version of the registry the champion. The
// promotion of Set.Previous is the way back. An error is a refusal: nothing is changed.
func (m *Models) Promote(writes *store.Batch, candidate *Candidate) (*Change, error) {
	p := &m.Set().Pipeline
	next := m.registry.clone()
	evicted, refused := next.promote(candidate.Version, p.SchemaHash, &p.Model, m.now())
	if refused != nil {
		return nil, refused
	}
	return m.change(writes, next, candidate, evicted)
}

// Archive puts into writes what sends a challenger to the archive. An error is a
// refusal: nothing is changed.
func (m *Models) Archive(writes *store.Batch, leaver *Candidate) (*Change, error) {
	next := m.registry.clone()
	evicted, refused := next.retire(leaver.Version, &m.Set().Pipeline.Model, m.now())
	if refused != nil {
		return nil, refused
	}
	return m.change(writes, next, leaver, evicted)
}

// Finish puts into writes how a pass of training ended, together with the role of
// what it made. candidate is nil when it made nothing. A version that cannot be
// registered any more is a pass that failed. An error is a mistake in the code.
func (m *Models) Finish(writes *store.Batch, pass Pass, candidate *Candidate) (*Change, error) {
	next := m.registry.clone()
	last := &LastTrain{Status: pass.Status, Reason: pass.Reason, At: m.now()}
	var evicted []string
	if candidate != nil {
		var refused error
		if evicted, refused = m.register(next, candidate); refused != nil {
			candidate.Close()
			candidate = nil
			last.Status, last.Reason = StatusFailed, refused.Error()
		} else {
			last.Version = candidate.Version
		}
	}
	next.LastTrain = last
	return m.change(writes, next, candidate, evicted)
}

// Decided is a decision as the samples and the counters see it.
type Decided struct {
	// Time is the time of the event, or of the evaluation when no event has led to
	// the decision.
	Time time.Time
	Key  string
	// EventType is empty when no event has led to the decision.
	EventType string
	Vector    []float64
	// Scores are what the members of the set gave, in their order.
	Scores []Scored
	// FlagAt and ActAt are the thresholds the decision was made by.
	FlagAt, ActAt float64
}

// Add counts a decision and gives its vector to the reservoir. It is called for every
// decision in the order of the records. The first change since the last Put also puts
// the counters into writes, so that the size of writes is right.
func (m *Models) Add(writes *store.Batch, d *Decided) error {
	set := m.Set()
	var champion *float64
	counted := false
	for i := range set.Members {
		member, scored := &set.Members[i], &d.Scores[i]
		if scored.Failure != "" {
			continue
		}
		counted = true
		if member.Role == RoleChampion {
			champion = &scored.Calibrated
		}
		v := m.registry.find(member.Version)
		v.Scored++
		if scored.Calibrated >= d.FlagAt {
			v.AboveFlag++
		}
		if scored.Calibrated >= d.ActAt {
			v.AboveAct++
		}
	}
	if counted && !m.registryChanged {
		m.registryChanged = true
		if err := putRegistry(writes, set.Pipeline.Name, m.registry); err != nil {
			return err
		}
	}
	if set.Pipeline.Model.Train.Reservoir == 0 {
		return nil
	}
	if err := m.reservoir.add(writes, &set.Pipeline, d, champion); err != nil {
		return err
	}
	if m.countsChanged {
		return nil
	}
	m.countsChanged = true
	return m.putCounts(writes)
}

func (m *Models) putCounts(writes *store.Batch) error {
	key := countsKey(m.Set().Pipeline.Name)
	encoded, err := m.reservoir.counts.encode()
	if err != nil {
		return fmt.Errorf("encode %s: %w", key, err)
	}
	writes.Put(key, encoded)
	return nil
}

// Put puts the counters as they are now into writes, when they have changed since the
// last call. The batch must be written before the next Add.
func (m *Models) Put(writes *store.Batch) error {
	if m.registryChanged {
		if err := putRegistry(writes, m.Set().Pipeline.Name, m.registry); err != nil {
			return err
		}
	}
	if m.countsChanged {
		if err := m.putCounts(writes); err != nil {
			return err
		}
	}
	m.registryChanged, m.countsChanged = false, false
	return nil
}
