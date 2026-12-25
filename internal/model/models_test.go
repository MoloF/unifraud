package model

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/store"
)

func (b *bench) version(version string) Version {
	b.t.Helper()
	registry, err := ReadRegistry(b.t.Context(), b.store, b.pipeline().Name)
	if err != nil {
		b.t.Fatal(err)
	}
	v := registry.find(version)
	if v == nil {
		b.t.Fatalf("the registry has no %s", version)
	}
	return *v
}

// The operations of an administrator through the storage, with a look at what is written.
func TestModels_registry(t *testing.T) {
	p := usual(t)
	p.Model.MaxArchived = 2
	b := newBench(t, p)
	for _, version := range []string{"v1", "v2", "v3"} {
		if err := b.upload(bundleOf(t, &p, version, config.AlgoGBDT)); err != nil {
			t.Fatal(err)
		}
	}
	b.checkMembers("v1:champion", "v2:challenger", "v3:challenger")
	if err := b.upload(bundleOf(t, &p, "v4", config.AlgoIForest)); err != nil {
		t.Fatal(err)
	}
	b.checkRoles("v1:champion", "v2:archived", "v3:challenger", "v4:challenger")
	b.checkMembers("v1:champion", "v3:challenger", "v4:challenger")

	// v2 comes back from the archive, v1 goes there; then the way back.
	if err := b.promote("v2"); err != nil {
		t.Fatal(err)
	}
	b.checkMembers("v2:champion", "v3:challenger", "v4:challenger")
	if err := b.promote(b.models.Set().Previous); err != nil {
		t.Fatal(err)
	}
	b.checkMembers("v1:champion", "v3:challenger", "v4:challenger")
	if err := b.promote(b.models.Set().Previous); err != nil {
		t.Fatal(err)
	}
	b.checkRoles("v1:archived", "v2:champion", "v3:challenger", "v4:challenger")

	// Over the limit of the archive v1 would go, but it is the way back. The bundle goes
	// together with the version.
	if err := b.archive("v4"); err != nil {
		t.Fatal(err)
	}
	if err := b.archive("v3"); err != nil {
		t.Fatal(err)
	}
	b.checkRoles("v1:archived", "v2:champion", "v3:archived")
	b.checkBundles("v1", "v2", "v3")

	before, set := dump(t, b.store, nil), b.models.Set()
	other := bundleOf(t, &Pipeline{Name: p.Name, SchemaHash: hashB, Features: p.Features}, "v5", config.AlgoGBDT)
	for name, refused := range map[string]error{
		"promote a stranger":   b.promote("v9"),
		"promote the champion": b.promote("v2"),
		"archive the champion": b.archive("v2"),
		"archive a stranger":   b.archive("v9"),
		"register it again":    b.upload(bundleOf(t, &p, "v1", config.AlgoGBDT)),
		"another schema":       b.upload(other),
	} {
		if refused == nil {
			t.Errorf("%s: it is not refused", name)
		}
	}
	checkDump(t, dump(t, b.store, nil), before)
	if b.models.Set() != set {
		t.Error("a refusal has changed the set")
	}

	// A new start gives the same.
	b.open(p)
	b.checkMembers("v2:champion")
	if b.models.Set().Previous != "v1" {
		t.Errorf("the previous champion is %q, want v1", b.models.Set().Previous)
	}
}

// checkBundles compares the bundles of the storage with a list; the registry must have
// the same versions.
func (b *bench) checkBundles(versions ...string) {
	b.t.Helper()
	bundles := dump(b.t, b.store, []byte("mb/"))
	if len(bundles) != len(versions) || len(b.roles()) != len(versions) {
		b.t.Errorf("%d bundles and %d versions, want %d", len(bundles), len(b.roles()), len(versions))
	}
	for _, version := range versions {
		if _, ok := bundles["mb/"+b.pipeline().Name+"/"+version]; !ok {
			b.t.Errorf("there is no bundle of %s", version)
		}
	}
}

func TestModels_noChallengers(t *testing.T) {
	p := usual(t)
	p.Model.MaxChallengers = 0
	b := newBench(t, p)
	for _, version := range []string{"v1", "v2"} {
		if err := b.upload(bundleOf(t, &p, version, config.AlgoGBDT)); err != nil {
			t.Fatal(err)
		}
	}
	b.checkRoles("v1:champion", "v2:archived")
	b.checkMembers("v1:champion")
	if err := b.promote("v2"); err != nil {
		t.Fatal(err)
	}
	b.checkMembers("v2:champion")
}

func TestModels_nobodyIsPromotedAlone(t *testing.T) {
	p := usual(t)
	p.Model.AutoPromoteFirst = false
	b := newBench(t, p)
	if err := b.upload(bundleOf(t, &p, "v1", config.AlgoGBDT)); err != nil {
		t.Fatal(err)
	}
	b.checkMembers("v1:challenger")
	if err := b.promote("v1"); err != nil {
		t.Fatal(err)
	}
	b.checkMembers("v1:champion")
	if b.models.Set().Previous != "" {
		t.Errorf("the previous champion is %q, want none", b.models.Set().Previous)
	}
}

// Until Install nothing is another way, in memory or in the storage: the batch may still
// be refused.
func TestModels_changeIsNotInForce(t *testing.T) {
	p := usual(t)
	b := newBench(t, p)
	if err := b.upload(bundleOf(t, &p, "v1", config.AlgoGBDT)); err != nil {
		t.Fatal(err)
	}
	b.decide(stream(10)...)
	before, set := dump(t, b.store, nil), b.models.Set()
	for name, change := range map[string]func(writes *store.Batch) (*Change, error){
		"register": func(writes *store.Batch) (*Change, error) {
			candidate, err := b.models.Check(t.Context(), bundleOf(t, &p, "v2", config.AlgoIForest))
			if err != nil {
				return nil, err
			}
			return b.models.Register(writes, candidate)
		},
		"finish": func(writes *store.Batch) (*Change, error) {
			return b.models.Finish(writes, Pass{Status: StatusFailed, Reason: "no luck"}, nil)
		},
	} {
		writes := store.NewBatch()
		if _, err := change(writes); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if writes.Len() == 0 || b.models.Set() != set {
			t.Errorf("%s: %d operations, and the set is another one: %v", name, writes.Len(), b.models.Set() != set)
		}
	}
	checkDump(t, dump(t, b.store, nil), before)
	// The counters go on from where they were.
	b.decide(stream(5)...)
	b.checkRoles("v1:champion")
	if scored := b.version("v1").Scored; scored != 15 {
		t.Errorf("the champion has scored %d vectors, want 15", scored)
	}
}

// The bundle, the role, what is evicted and the end of the pass are in one batch.
func TestModelsFinish(t *testing.T) {
	p := usual(t)
	p.Model.MaxChallengers, p.Model.MaxArchived = 1, 1
	b := newBench(t, p)
	b.decide(stream(1200)...)
	var versions []string
	for range 3 {
		last := b.train()
		b.checkTrained(last, StatusDone, "")
		versions = append(versions, last.Version)
	}
	b.checkRoles(versions[0]+":champion", versions[1]+":archived", versions[2]+":challenger")

	pass, err := runPass(t.Context(), &b.models.options, &Job{Pipeline: p, FlagAt: 0.99})
	if err != nil {
		t.Fatal(err)
	}
	candidate, err := b.models.Check(t.Context(), pass.Bundle)
	if err != nil {
		t.Fatal(err)
	}
	writes := store.NewBatch()
	if _, err := b.models.Finish(writes, pass, candidate); err != nil {
		t.Fatal(err)
	}
	// The new bundle, the one that is evicted and the registry.
	if writes.Len() != 3 {
		t.Errorf("a publication has %d operations, want 3", writes.Len())
	}
	b.finish(pass)
	b.checkRoles(versions[0]+":champion", versions[2]+":archived", candidate.Version+":challenger")
	b.checkBundles(versions[0], versions[2], candidate.Version)
}

func TestModelsFinish_failures(t *testing.T) {
	p := usual(t)
	b := newBench(t, p)
	b.decide(stream(1200)...)
	first := b.train()
	b.checkTrained(first, StatusDone, "")
	pass, err := runPass(t.Context(), &b.models.options, &Job{Pipeline: p, FlagAt: 0.99})
	if err != nil {
		t.Fatal(err)
	}

	// Another version of the same name came first, after the check.
	candidate, err := b.models.Check(t.Context(), pass.Bundle)
	if err != nil {
		t.Fatal(err)
	}
	b.checkTrained(b.finish(pass), StatusDone, "")
	err = b.commit(func(writes *store.Batch) (*Change, error) { return b.models.Finish(writes, pass, candidate) })
	if err != nil {
		t.Fatal(err)
	}
	b.checkTrained(b.models.Set().LastTrain, StatusFailed, "has this version already")
	roles := b.roles()

	// The features changed during the pass.
	pass, err = runPass(t.Context(), &b.models.options, &Job{Pipeline: p, FlagAt: 0.99})
	if err != nil {
		t.Fatal(err)
	}
	next := p
	next.SchemaHash = hashB
	b.follow(next)
	b.checkTrained(b.finish(pass), StatusFailed, "schema: manifest.schema_hash is not "+hashB)
	b.checkRoles(roles...)
}

// The features of the pipeline change and change back: the champion waits, and what the
// new ones give stands as a challenger.
func TestModelsFollow_anotherSchema(t *testing.T) {
	p := usual(t)
	b := newBench(t, p)
	b.decide(stream(1200)...)
	first := b.train()
	b.checkTrained(first, StatusDone, "")

	next := p
	next.SchemaHash, next.Features = hashB, append([]string{"visits_7d"}, p.Features...)
	b.follow(next)
	b.checkMembers(first.Version + ":champion:schema_mismatch")
	scored := b.version(first.Version).Scored
	decisions := stream(1200)
	for i := range decisions {
		decisions[i].Vector = append([]float64{float64(i % 5)}, decisions[i].Vector...)
	}
	b.decide(decisions...)
	if got := b.version(first.Version).Scored; got != scored {
		t.Errorf("a champion of other features has scored %d vectors", got-scored)
	}
	checkRows(t, b, 1200)
	second := b.train()
	b.checkTrained(second, StatusDone, "")
	b.checkMembers(first.Version+":champion:schema_mismatch", second.Version+":challenger")
	if err := b.promote(first.Version); err == nil {
		t.Error("the champion of other features was promoted")
	}

	b.follow(p)
	b.checkMembers(first.Version+":champion", second.Version+":challenger:schema_mismatch")
	if err := b.promote(second.Version); err == nil || !strings.Contains(err.Error(), "other features") {
		t.Errorf("the promotion of a version of other features gives %v", err)
	}
	b.decide(stream(3)...)
	if got := b.version(first.Version).Scored; got != scored+3 {
		t.Errorf("the champion has scored %d vectors, want %d", got, scored+3)
	}
}

// A new config that says nothing new about the model changes nothing: the scorers stay
// the ones they were, though the bundles are gone from the storage.
func TestModelsFollow_keepsTheScorers(t *testing.T) {
	p := usual(t)
	b := newBench(t, p)
	b.decide(stream(1200)...)
	first, second := b.train(), b.train()
	before := b.models.Set()
	b.apply(func(writes *store.Batch) error {
		writes.Delete(bundleKey(p.Name, first.Version))
		writes.Delete(bundleKey(p.Name, second.Version))
		return nil
	})
	b.follow(p)
	b.checkMembers(first.Version+":champion", second.Version+":challenger")
	for i := range before.Members {
		if b.models.Set().Members[i].scorer != before.Members[i].scorer {
			t.Errorf("the scorer of %s is another one", before.Members[i].Version)
		}
	}
	checkRows(t, b, 1200)
	if last := b.models.Set().LastTrain; *last != *second {
		t.Errorf("the last pass is %+v, want %+v", last, second)
	}
}

func TestModelsFollow_algoNone(t *testing.T) {
	p := usual(t)
	b := newBench(t, p)
	b.decide(stream(1200)...)
	first := b.train()
	next := p
	next.Model.Algo = config.AlgoNone
	b.follow(next)
	b.checkMembers()
	b.checkRoles(first.Version + ":champion")
	// The samples pile up all the same.
	b.decide(stream(100)...)
	checkRows(t, b, 1300)
	b.follow(p)
	b.checkMembers(first.Version + ":champion")
}

// A new config lets fewer challengers in: the newest ones stay, and the others go with the
// next registration.
func TestModelsFollow_fewerChallengers(t *testing.T) {
	p := usual(t)
	p.Model.MaxChallengers = 3
	b := newBench(t, p)
	for _, version := range []string{"v1", "v2", "v3", "v4"} {
		if err := b.upload(bundleOf(t, &p, version, config.AlgoGBDT)); err != nil {
			t.Fatal(err)
		}
	}
	next := p
	next.Model.MaxChallengers = 1
	b.follow(next)
	b.checkMembers("v1:champion", "v4:challenger")
	b.checkRoles("v1:champion", "v2:challenger", "v3:challenger", "v4:challenger")
	// Without v4 the place is of v3, as it would be after a new start.
	if err := b.archive("v4"); err != nil {
		t.Fatal(err)
	}
	b.checkMembers("v1:champion", "v3:challenger")
	b.decide(stream(3)...)
	if scored := b.version("v3").Scored; scored != 3 {
		t.Errorf("v3 has scored %d vectors, want 3", scored)
	}
	// One that is not in memory can still become the champion.
	if err := b.promote("v2"); err != nil {
		t.Fatal(err)
	}
	b.checkMembers("v2:champion", "v3:challenger")
	if err := b.upload(bundleOf(t, &p, "v5", config.AlgoGBDT)); err != nil {
		t.Fatal(err)
	}
	b.checkRoles("v1:archived", "v2:champion", "v3:archived", "v4:archived", "v5:challenger")
	b.checkMembers("v2:champion", "v5:challenger")
}

// lowered has v1 as the champion and the challengers v2, v3 and v4, and a config that lets
// only the newest of them in.
func lowered(t *testing.T, bundle func(p *Pipeline, version string) []byte) *bench {
	t.Helper()
	p := usual(t)
	p.Model.MaxChallengers = 3
	p.Model.Remote.Timeout = waitLimit
	b := newBench(t, p)
	for _, version := range []string{"v1", "v2", "v3", "v4"} {
		if err := b.upload(bundle(&p, version)); err != nil {
			t.Fatal(err)
		}
	}
	p.Model.MaxChallengers = 1
	b.follow(p)
	b.checkMembers("v1:champion", "v4:challenger")
	return b
}

func gbdtBundle(t *testing.T) func(p *Pipeline, version string) []byte {
	return func(p *Pipeline, version string) []byte { return bundleOf(t, p, version, config.AlgoGBDT) }
}

// The version whose turn it is has a bundle that was spoiled meanwhile. The change is made
// all the same, and the version stands in the set with the reason, as after a new start.
func TestModels_spoiledBundleOfTheNext(t *testing.T) {
	for _, tt := range []struct {
		name string
		do   func(b *bench) error
		want []string
	}{
		{"archive", func(b *bench) error { return b.archive("v4") }, []string{"v1:champion", "v3:challenger:error"}},
		{"promotion", func(b *bench) error { return b.promote("v4") }, []string{"v4:champion", "v3:challenger:error"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := lowered(t, gbdtBundle(t))
			good := bundleOf(t, b.pipeline(), "v3", config.AlgoGBDT)
			b.put(bundleKey(b.pipeline().Name, "v3"), string(good[:100]))
			if err := tt.do(b); err != nil {
				t.Fatal(err)
			}
			b.checkMembers(tt.want...)
			b.checkAsAfterRestart("the change")
			if text := b.log.text(); !strings.Contains(text, `"msg":"a model is not loaded"`) || !strings.Contains(text, `"version":"v3"`) {
				t.Errorf("the log is %s", text)
			}
			b.decide(stream(3)...)
			if scored := b.version("v3").Scored; scored != 0 {
				t.Errorf("a version without a scorer has scored %d vectors", scored)
			}
			// When it goes, the one before it has its turn.
			if err := b.archive("v3"); err != nil {
				t.Fatal(err)
			}
			b.checkMembers(tt.want[0], "v2:challenger")
			b.checkAsAfterRestart("the next change")
		})
	}
}

// The storage fails, or the one who asked goes, while the next version is read: nothing is
// changed, and the version is not told as one that does not load.
func TestModels_nextIsNotRead(t *testing.T) {
	for name, prepare := range map[string]func(ctx context.Context, m *Models) (*Candidate, error){
		"archive":   func(ctx context.Context, m *Models) (*Candidate, error) { return m.Leaver(ctx, "v4") },
		"promotion": func(ctx context.Context, m *Models) (*Candidate, error) { return m.Candidate(ctx, "v4") },
	} {
		t.Run(name, func(t *testing.T) {
			b := lowered(t, gbdtBundle(t))
			set, told := b.models.Set(), b.log.text()
			whole := b.models.options.Store
			b.models.options.Store = &failing{Store: whole, broken: true, under: "mb/"}
			if candidate, err := prepare(t.Context(), b.models); candidate != nil || !errors.Is(err, store.ErrGet) || !errors.Is(err, errBroken) {
				t.Errorf("the error is %v, want the failure of the storage", err)
			}
			b.models.options.Store = whole
			// The time is over at one look at it after another.
			interrupted := 0
			for left := 0; ; left++ {
				candidate, err := prepare(&countdown{Context: t.Context(), left: left}, b.models)
				if err == nil {
					candidate.Close()
					break
				}
				if interrupted++; !errors.Is(err, errCountdown) {
					t.Fatalf("after %d looks at the time the error is %v", left, err)
				}
			}
			if interrupted == 0 {
				t.Error("nobody looks at the time")
			}
			if b.models.Set() != set || b.log.text() != told {
				t.Errorf("the set is another one: %t, the log is %s", b.models.Set() != set, b.log.text())
			}
		})
	}
}

// checkAsAfterRestart compares the set with the one a new start on the same storage makes.
func (b *bench) checkAsAfterRestart(after string) {
	b.t.Helper()
	options := b.options()
	options.Log = slog.New(slog.DiscardHandler)
	options.Now = func() time.Time { return b.clock }
	restarted, err := Open(b.t.Context(), options, *b.pipeline())
	if err != nil {
		b.t.Fatalf("after %s: open the models: %v", after, err)
	}
	defer restarted.Close()
	said := func(set *Set) string {
		text := fmt.Sprintf("previous %q, last pass %+v", set.Previous, set.LastTrain)
		if set.LastTrain != nil {
			text = fmt.Sprintf("previous %q, last pass %+v", set.Previous, *set.LastTrain)
		}
		for i := range set.Members {
			m := &set.Members[i]
			text += fmt.Sprintf("\n%s %s %s failure %q load error %q typical %v", m.Version, m.Role, m.Algo, m.Failure, m.LoadError, m.Typical())
			if m.Failure == "" {
				text += fmt.Sprintf(" score %v", m.Score(b.t.Context(), make([]float64, len(set.Pipeline.Features))))
			}
		}
		return text
	}
	if got, want := said(b.models.Set()), said(restarted.Set()); got != want {
		b.t.Fatalf("after %s the pipeline scores by\n%s\nand after a new start by\n%s", after, got, want)
	}
}

// Whatever is done and in whatever order, a pipeline scores by the versions it would score
// by after a new start. Some of the bundles that nobody has in memory are spoiled.
func TestModels_asAfterRestart(t *testing.T) {
	done := map[string]int{}
	spoiled, calledUp, broken := 0, 0, 0
	for seed := range uint64(10) {
		random := newRandom(seed)
		p := usual(t)
		b := newBench(t, p)
		other := p
		other.SchemaHash = hashB
		number := 0
		for step := range 400 {
			var before []string
			for _, m := range b.models.Set().Members {
				before = append(before, m.Version)
			}
			version := "nobody"
			if known := b.roles(); len(known) > 0 {
				version, _, _ = strings.Cut(known[random.IntN(len(known))], ":")
			}
			if len(before) > 0 && random.IntN(2) == 0 {
				version = before[random.IntN(len(before))]
			}
			now := *b.pipeline()
			var name string
			var err error
			// A new version puts the ones over the limit away. With a low limit there are
			// few of them, or no older one would ever have its turn.
			switch choice := random.IntN(20); {
			case choice < 1 || now.Model.MaxChallengers > 2 && choice < 10:
				name = "register"
				number++
				err = b.upload(bundleOf(t, &now, fmt.Sprintf("v%d", number), []string{config.AlgoGBDT, config.AlgoIForest}[number%2]))
			case choice < 12:
				name = "promote"
				err = b.promote(version)
			case choice < 16:
				name = "archive"
				err = b.archive(version)
			case choice < 19:
				name = "follow"
				next := p
				if random.IntN(5) == 0 {
					next = other
				}
				next.Model.MaxChallengers, next.Model.MaxArchived = []int{0, 1, 2, 6}[random.IntN(4)], random.IntN(4)
				if random.IntN(8) == 0 {
					next.Model.Algo = config.AlgoNone
				}
				b.follow(next)
			default:
				name = "finish"
				b.finish(Pass{Status: StatusSkipped, Reason: "not enough samples"})
			}
			if err == nil {
				done[name]++
			}
			b.checkAsAfterRestart(fmt.Sprintf("seed %d, step %d: %s, error %v,", seed, step, name, err))
			for _, m := range b.models.Set().Members {
				if !slices.Contains(before, m.Version) && (name == "archive" || name == "promote" && m.Role == RoleChallenger) {
					calledUp++
					if m.LoadError != "" {
						broken++
					}
				}
			}
			// One that is in memory works on, and after a new start it would not.
			inMemory := slices.ContainsFunc(b.models.Set().Members, func(m Member) bool { return m.Version == version })
			key := bundleKey(p.Name, version)
			if _, ok := dump(t, b.store, nil)[string(key)]; ok && !inMemory && random.IntN(3) == 0 {
				b.put(key, "{")
				spoiled++
			}
		}
	}
	if len(done) != 5 || done["promote"] < 100 || done["archive"] < 100 || spoiled < 100 || calledUp < 20 || broken < 3 {
		t.Errorf("%v, %d bundles spoiled, %d versions had their turn, %d of them do not load; the test checks too little", done, spoiled, calledUp, broken)
	}
}

// A version the set lacks by a mistake in the code is not passed over in silence.
func TestNewSet_nothingLoaded(t *testing.T) {
	p := usual(t)
	r, _ := registryOf(t, &p.Model, "v1", "v2")
	for i := range r.Versions {
		r.Versions[i].SchemaHash = p.SchemaHash
	}
	set := newSet(p, r, map[string]loaded{"v1": {scorer: &scorer{}}})
	if len(set.Members) != 2 || set.Members[0].Failure != "" {
		t.Fatalf("the set has %+v, want v1 and v2", set.Members)
	}
	if lost := set.Members[1]; lost.Version != "v2" || lost.Failure != failureError || lost.LoadError == "" {
		t.Errorf("the version nobody has loaded is %+v, want a failure with its reason", lost)
	}
}

func TestModelsAdd_counters(t *testing.T) {
	p := usual(t)
	b := newBench(t, p)
	if err := b.upload(bundleOf(t, &p, "v1", config.AlgoGBDT)); err != nil {
		t.Fatal(err)
	}
	if err := b.upload(bundleOf(t, &p, "v2", config.AlgoIForest)); err != nil {
		t.Fatal(err)
	}
	low, high := []float64{1, 10}, []float64{9, 10}
	set := b.models.Set()
	champion, challenger := set.Members[0].Score(t.Context(), high), set.Members[1].Score(t.Context(), high)
	if champion.Calibrated <= challenger.Calibrated {
		t.Fatalf("the scores are %+v and %+v, want the champion higher", champion, challenger)
	}
	decide := func(vector []float64, flagAt, actAt float64) {
		b.decide(Decided{Time: start, Key: "a", Vector: vector, FlagAt: flagAt, ActAt: actAt})
	}
	decide(low, champion.Calibrated, champion.Calibrated)
	decide(high, champion.Calibrated, champion.Calibrated)     // both thresholds for the champion alone
	decide(high, challenger.Calibrated, 1)                     // the first threshold for both
	decide([]float64{1}, 0, 0)                                 // a failure is not counted
	decide(high, challenger.Calibrated, challenger.Calibrated) // everything for both
	for _, want := range []Version{
		{Version: "v1", Scored: 4, AboveFlag: 3, AboveAct: 2}, {Version: "v2", Scored: 4, AboveFlag: 2, AboveAct: 1},
	} {
		got := b.version(want.Version)
		if got.Scored != want.Scored || got.AboveFlag != want.AboveFlag || got.AboveAct != want.AboveAct {
			t.Errorf("%s has the counters %d, %d and %d, want %d, %d and %d",
				want.Version, got.Scored, got.AboveFlag, got.AboveAct, want.Scored, want.AboveFlag, want.AboveAct)
		}
	}

	// The score of a row is the one of the champion, and a row without it has none.
	rows := dump(t, b.store, []byte("v/"))
	if row := rows["v/user-orders/r/0000000002"]; !strings.Contains(row, fmt.Sprintf(`"score":%v}`, champion.Calibrated)) {
		t.Errorf("the row is %s, want the score %v", row, champion.Calibrated)
	}
	if row := rows["v/user-orders/r/0000000004"]; strings.Contains(row, "score") {
		t.Errorf("the row is %s, want none of a score", row)
	}

	// They go on after a new start and after a change of the role.
	b.open(p)
	if err := b.promote("v2"); err != nil {
		t.Fatal(err)
	}
	decide(low, 1, 1)
	if v1, v2 := b.version("v1").Scored, b.version("v2").Scored; v1 != 4 || v2 != 5 {
		t.Errorf("the counters are %d and %d, want 4 and 5", v1, v2)
	}
}

// Every batch holds what the decisions before its end gave and nothing of the ones after
// it.
func TestModelsPut_everyBatch(t *testing.T) {
	p := usual(t)
	b := newBench(t, p)
	if err := b.upload(bundleOf(t, &p, "v1", config.AlgoGBDT)); err != nil {
		t.Fatal(err)
	}
	seen := func(writes *store.Batch) (int64, int64) {
		if err := b.store.Apply(t.Context(), writes); err != nil {
			t.Fatal(err)
		}
		counts, err := readCounts(t.Context(), b.store, p.Name)
		if err != nil {
			t.Fatal(err)
		}
		return counts.seen, b.version("v1").Scored
	}
	total := int64(0)
	for _, size := range []int{1, 5, 2} {
		writes := store.NewBatch()
		for _, d := range stream(size) {
			d.Scores = []Scored{b.models.Set().Members[0].Score(t.Context(), d.Vector)}
			if err := b.models.Add(writes, &d); err != nil {
				t.Fatal(err)
			}
			total++
		}
		// The size of the batch counts the counters from the first decision on.
		if operations := writes.Len(); operations != size+2 {
			t.Errorf("a batch of %d decisions has %d operations before its end, want %d", size, operations, size+2)
		}
		if err := b.models.Put(writes); err != nil {
			t.Fatal(err)
		}
		if decisions, scored := seen(writes); decisions != total || scored != total {
			t.Errorf("the storage has %d decisions and %d scores, want %d", decisions, scored, total)
		}
		// Without a decision nothing is written.
		writes = store.NewBatch()
		if err := b.models.Put(writes); err != nil || writes.Len() != 0 {
			t.Errorf("an empty batch has %d operations and the error %v", writes.Len(), err)
		}
	}
}

func TestOpen_storageFailure(t *testing.T) {
	b := newBench(t, usual(t))
	broken := &failing{Store: b.store, broken: true}
	b.store = broken
	p := *b.pipeline()
	if _, err := Open(t.Context(), b.options(), p); !errors.Is(err, store.ErrGet) || !errors.Is(err, errBroken) {
		t.Errorf("the error of a start is %v, want the failure of the storage", err)
	}
	b.models.options.Store = broken
	if _, err := b.models.Prepare(t.Context(), p); !errors.Is(err, store.ErrGet) {
		t.Errorf("the error of a new config is %v, want the failure of the storage", err)
	}
	if _, err := b.models.Check(t.Context(), bundleOf(t, &p, "v1", config.AlgoGBDT)); !errors.Is(err, store.ErrGet) {
		t.Errorf("the error of a check is %v, want the failure of the storage", err)
	}
}

// A storage that fails while a bundle is read is not a bundle that is wrong: the version
// must not be told as one that does not load.
func TestOpen_storageFailureOfABundle(t *testing.T) {
	p := usual(t)
	b := newBench(t, p)
	if err := b.upload(bundleOf(t, &p, "v1", config.AlgoGBDT)); err != nil {
		t.Fatal(err)
	}
	b.store = &failing{Store: b.store, broken: true, under: "mb/"}
	if _, err := Open(t.Context(), b.options(), p); !errors.Is(err, store.ErrGet) || !strings.Contains(err.Error(), "read mb/user-orders/v1: ") {
		t.Errorf("the error is %v, want the failure of the storage with the key", err)
	}
	if text := b.log.text(); strings.Contains(text, "a model is not loaded") {
		t.Errorf("the log has %s", text)
	}
}

// The log has every change of a role: of the version an action is about, and of the ones
// that make room for it.
func TestChangeInstall_tellsRoles(t *testing.T) {
	p := usual(t)
	p.Model.MaxChallengers = 1
	b := newBench(t, p)
	told := 0
	check := func(action string, err error, want ...string) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", action, err)
		}
		lines := strings.Split(strings.TrimSpace(b.log.text()), "\n")[told:]
		told += len(lines)
		if len(lines) != len(want) {
			t.Fatalf("%s: the log has %q, want %d lines", action, lines, len(want))
		}
		for i, line := range lines {
			var fields struct{ Level, Msg, Pipeline, Version, Algo, Role string }
			if err := json.Unmarshal([]byte(line), &fields); err != nil {
				t.Fatal(err)
			}
			if got := fields.Version + ":" + fields.Role; got != want[i] || fields.Level != "INFO" || fields.Msg != "a model has a new role" || fields.Pipeline != p.Name || fields.Algo == "" {
				t.Errorf("%s: the line %d of the log is %s, want %s", action, i, line, want[i])
			}
		}
	}
	upload := func(version string) error { return b.upload(bundleOf(t, &p, version, config.AlgoIForest)) }
	check("the first upload", upload("v1"), "v1:champion")
	check("the second upload", upload("v2"), "v2:challenger")
	check("the third upload", upload("v3"), "v2:archived", "v3:challenger")
	check("a promotion", b.promote("v3"), "v1:archived", "v3:champion")
}

// Nothing piles up over many publications and new configs.
func TestModels_leaks(t *testing.T) {
	checkGoroutines(t)
	service, counted := newWatchedService(t)
	p := usual(t)
	p.Model.Remote.Timeout = waitLimit
	p.Model.MaxArchived = 3
	b := newBench(t, p)
	if err := b.upload(remoteBundle(t, &p, "champion", service.URL)); err != nil {
		t.Fatal(err)
	}
	// Anybody may look at the set at any time.
	stop := make(chan struct{})
	var readers sync.WaitGroup
	for range 4 {
		readers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				set := b.models.Set()
				for i := range set.Members {
					if member := &set.Members[i]; member.Version == "" || member.LoadError != "" {
						t.Errorf("the set has %+v", member)
						return
					}
				}
				time.Sleep(100 * time.Microsecond)
			}
		})
	}
	// The workers score between two changes.
	score := func() {
		var workers sync.WaitGroup
		for range 8 {
			workers.Go(func() {
				set := b.models.Set()
				for i := range set.Members {
					if scored := set.Members[i].Score(t.Context(), []float64{1, 2}); scored.Failure != set.Members[i].Failure {
						t.Errorf("%s gives %+v", set.Members[i].Version, scored)
					}
				}
			})
		}
		workers.Wait()
	}
	for i := range 20 {
		version := fmt.Sprintf("v%02d", i)
		data := bundleOf(t, &p, version, config.AlgoIForest)
		if i%2 == 0 {
			data = remoteBundle(t, &p, version, service.URL)
		}
		if err := b.upload(data); err != nil {
			t.Fatal(err)
		}
		if i%5 == 4 {
			if err := b.promote(version); err != nil {
				t.Fatal(err)
			}
		}
		if bundles, versions := len(dump(t, b.store, []byte("mb/"))), len(b.roles()); bundles != versions || versions > 1+2+3+1 {
			t.Fatalf("after %d publications there are %d bundles and %d versions", i+1, bundles, versions)
		}
		score()
		if members := len(b.models.Set().Members); members > 3 {
			t.Fatalf("%d scorers are in memory, want 3 at most", members)
		}
	}
	for i := range 200 {
		next := p
		next.Model.Remote.Timeout = waitLimit - time.Duration(i%3)*time.Second
		if i%4 == 1 {
			next.SchemaHash = hashB
		}
		b.follow(next)
		score()
	}
	b.follow(p)
	close(stop)
	readers.Wait()
	b.models.Close()
	b.checkMembers()
	waitFor(t, "end of the connections", func() bool { return counted.open.Load() == 0 })
}
