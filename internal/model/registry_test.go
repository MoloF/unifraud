package model

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/store"
)

// canonRegistry is a value as the engine writes it, with every field there may be.
var canonRegistry = `{"v":1,"pipeline":"user-orders","champion":"20261216T100000Z-a1b2c3d4","previous":"20261209T100000Z-77aa01fe","versions":[` +
	`{"version":"20261209T100000Z-77aa01fe","algo":"iforest","role":"archived","schema_hash":"` + hashA + `",` +
	`"registered_at":"2026-12-09T10:00:02.000Z","promoted_at":"2026-12-09T10:00:02.000Z","archived_at":"2026-12-16T11:20:45.000Z",` +
	`"scored":951204,"above_flag":9410,"above_act":930},` +
	`{"version":"20261216T100000Z-a1b2c3d4","algo":"gbdt","role":"champion","schema_hash":"` + hashA + `",` +
	`"registered_at":"2026-12-16T10:00:03.000Z","promoted_at":"2026-12-16T11:20:45.000Z","scored":184220,"above_flag":1790,"above_act":171},` +
	`{"version":"churn.v2","algo":"remote","role":"challenger","schema_hash":"` + hashB + `",` +
	`"registered_at":"2026-12-17T10:00:03.120Z","scored":0,"above_flag":0,"above_act":0}],` +
	`"last_train":{"status":"done","version":"20261216T100000Z-a1b2c3d4","at":"2026-12-16T10:00:03.000Z"}}`

func TestRegistry_roundTrip(t *testing.T) {
	for _, text := range []string{
		canonRegistry,
		`{"v":1,"pipeline":"user-orders","versions":[]}`,
		`{"v":1,"pipeline":"user-orders","versions":[],"last_train":{"status":"skipped","reason":"not enough samples: 412 of 1000","at":"2026-12-16T10:00:03.000Z"}}`,
		`{"v":1,"pipeline":"user-orders","versions":[],"last_train":{"status":"failed","reason":"a < b & c","at":"2026-12-16T10:00:03.000Z"}}`,
	} {
		registry, err := decodeRegistry([]byte(text), "user-orders")
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		encoded, err := encodeRegistry("user-orders", registry)
		if err != nil {
			t.Fatal(err)
		}
		if string(encoded) != text {
			t.Errorf("the value came back as\n%s, want\n%s", encoded, text)
		}
	}
}

func TestReadRegistry_wrongValues(t *testing.T) {
	replace := func(old, new string) string {
		if !strings.Contains(canonRegistry, old) {
			t.Fatalf("the value has no %s", old)
		}
		return strings.Replace(canonRegistry, old, new, 1)
	}
	const versionOfChampion = `"version":"20261216T100000Z-a1b2c3d4","algo"`
	for _, tt := range []struct{ name, value, want string }{
		{"another version of the value", replace(`"v":1`, `"v":2`), "version 2"},
		{"no version of the value", replace(`"v":1,`, ``), "no version"},
		{"cut off", canonRegistry[:300], "not JSON"},
		{"two objects", canonRegistry + `{}`, "not JSON"},
		{"unknown field", replace(`"champion":`, `"unlucky":7,"champion":`), "unknown field"},
		{"unknown field of a version", replace(`"scored":0`, `"scored":0,"unlucky":7`), "unknown field"},
		{"null", replace(`"previous":"20261209T100000Z-77aa01fe"`, `"previous":null`), "null"},
		{"other type", replace(`"scored":951204`, `"scored":"951204"`), "wrong type"},
		{"no pipeline", replace(`"pipeline":"user-orders",`, ``), "missing"},
		{"another pipeline", replace(`"user-orders"`, `"unlucky"`), "another pipeline"},
		{"no versions", `{"v":1,"pipeline":"user-orders"}`, "missing"},
		{"no counter", replace(`,"above_act":930`, ``), "missing"},
		{"counter below zero", replace(`"above_act":930`, `"above_act":-930`), "below zero"},
		{"unknown role", replace(`"role":"champion"`, `"role":"unlucky"`), "role"},
		{"unknown algorithm", replace(`"algo":"iforest"`, `"algo":"unlucky"`), "algorithm"},
		{"empty hash", replace(hashB, ``), "hash"},
		{"form of a version", replace(`"churn.v2"`, `"unlucky/v2"`), "form"},
		{"version twice", replace(`"churn.v2"`, `"20261209T100000Z-77aa01fe"`), "twice"},
		{"champion without the role", replace(`"role":"champion"`, `"role":"challenger"`), "champion"},
		{"two champions", replace(`"role":"challenger"`, `"role":"champion"`), "champion"},
		{"no name of the champion", replace(`"champion":"20261216T100000Z-a1b2c3d4",`, ``), "champion"},
		{"other name of the champion", replace(`"champion":"20261216T100000Z-a1b2c3d4"`, `"champion":"churn.v2"`), "champion"},
		{"previous that is not there", replace(`"previous":"20261209T100000Z-77aa01fe"`, `"previous":"unlucky"`), "previous"},
		{"previous at work", replace(`"previous":"20261209T100000Z-77aa01fe"`, `"previous":"churn.v2"`), "previous"},
		{"archived without the time", replace(`"archived_at":"2026-12-16T11:20:45.000Z",`, ``), "archived_at"},
		{"time of the archive at work", replace(versionOfChampion, `"archived_at":"2026-12-16T11:20:45.000Z",`+versionOfChampion), "archived_at"},
		{"time in another zone", replace(`"2026-12-17T10:00:03.120Z"`, `"2026-12-17T13:00:03.120+03:00"`), "time"},
		{"time without milliseconds", replace(`"2026-12-17T10:00:03.120Z"`, `"2026-12-17T10:00:03Z"`), "time"},
		{"not a time", replace(`"2026-12-17T10:00:03.120Z"`, `"unlucky"`), "time"},
		{"unknown status", replace(`"status":"done"`, `"status":"unlucky"`), "status"},
		{"done without a version", replace(`"done","version":"20261216T100000Z-a1b2c3d4"`, `"done"`), "missing"},
		{"done with a reason", replace(`"status":"done"`, `"status":"done","reason":"unlucky"`), "reason"},
		{"failed without a reason", replace(`"done","version":"20261216T100000Z-a1b2c3d4"`, `"failed"`), "missing"},
		{"failed with an empty reason", replace(`"done","version":"20261216T100000Z-a1b2c3d4"`, `"failed","reason":""`), "missing"},
		{"failed with a version", replace(`"status":"done"`, `"status":"failed","reason":"unlucky"`), "version"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := newBench(t, usual(t))
			b.put(store.Key("mr", "user-orders"), tt.value)
			_, err := Open(t.Context(), b.options(), *b.pipeline())
			if err == nil || !strings.Contains(err.Error(), "read mr/user-orders: ") || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("the error is %v, want it to name the key and hold %q", err, tt.want)
			}
			if strings.Contains(err.Error(), "unlucky") || strings.Contains(err.Error(), "930") {
				t.Errorf("the error cites the value: %v", err)
			}
		})
	}
}

// registryOf makes a registry with a champion, its previous one and challengers by the
// real operations, one a minute.
func registryOf(t testing.TB, limits *config.Model, versions ...string) (*Registry, time.Time) {
	t.Helper()
	r, now := &Registry{}, serverTime
	for _, version := range versions {
		now = now.Add(time.Minute)
		if _, refused := r.register(Version{Version: version, Algo: "iforest", SchemaHash: hashA}, limits, now); refused != nil {
			t.Fatal(refused)
		}
	}
	return r, now.Add(time.Minute)
}

func rolesOf(r *Registry) string {
	var roles []string
	for _, v := range r.Versions {
		roles = append(roles, v.Version+":"+v.Role)
	}
	return strings.Join(roles, " ") + " champion=" + r.Champion + " previous=" + r.Previous
}

func checkRolesOf(t *testing.T, r *Registry, want string) {
	t.Helper()
	if got := rolesOf(r); got != want {
		t.Errorf("the registry is\n%s, want\n%s", got, want)
	}
	// Whatever an operation has left must be readable after a new start.
	encoded, err := encodeRegistry("user-orders", r)
	if err == nil {
		_, err = decodeRegistry(encoded, "user-orders")
	}
	if err != nil {
		t.Errorf("the registry does not read back: %v", err)
	}
}

func TestRegistryRegister(t *testing.T) {
	limits := config.Model{AutoPromoteFirst: true, MaxChallengers: 2, MaxArchived: 10}
	r, now := registryOf(t, &limits, "v1", "v2", "v3")
	checkRolesOf(t, r, "v1:champion v2:challenger v3:challenger champion=v1 previous=")
	if v := r.find("v1"); !v.PromotedAt.Equal(v.RegisteredAt) || v.PromotedAt.IsZero() {
		t.Errorf("the first champion is promoted at %v and registered at %v", v.PromotedAt, v.RegisteredAt)
	}

	// The third challenger sends the one registered first to the archive.
	if _, refused := r.register(Version{Version: "v4", Algo: "gbdt", SchemaHash: hashA}, &limits, now); refused != nil {
		t.Fatal(refused)
	}
	checkRolesOf(t, r, "v1:champion v2:archived v3:challenger v4:challenger champion=v1 previous=")
	if !r.find("v2").ArchivedAt.Equal(now) {
		t.Errorf("v2 is archived at %v, want %v", r.find("v2").ArchivedAt, now)
	}

	before := r.clone()
	if _, refused := r.register(Version{Version: "v2", Algo: "gbdt", SchemaHash: hashA}, &limits, now); refused == nil {
		t.Error("a version was registered twice")
	}
	checkRolesOf(t, r, rolesOf(before))

	// A lower limit empties the place for all that are over it.
	limits.MaxChallengers = 1
	if _, refused := r.register(Version{Version: "v5", Algo: "gbdt", SchemaHash: hashA}, &limits, now); refused != nil {
		t.Fatal(refused)
	}
	checkRolesOf(t, r, "v1:champion v2:archived v3:archived v4:archived v5:challenger champion=v1 previous=")
}

func TestRegistryRegister_limits(t *testing.T) {
	for _, tt := range []struct {
		name    string
		limits  config.Model
		evicted []string
		want    string
	}{
		{
			"nobody becomes the champion alone", config.Model{MaxChallengers: 2, MaxArchived: 10}, nil,
			"v1:archived v2:challenger v3:challenger champion= previous=",
		},
		{
			"no challengers", config.Model{AutoPromoteFirst: true, MaxArchived: 10}, nil,
			"v1:champion v2:archived v3:archived champion=v1 previous=",
		},
		{
			"neither challengers nor an archive", config.Model{AutoPromoteFirst: true}, []string{"v3"},
			"v1:champion champion=v1 previous=",
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r, now := registryOf(t, &tt.limits, "v1", "v2")
			evicted, refused := r.register(Version{Version: "v3", Algo: "gbdt", SchemaHash: hashA}, &tt.limits, now)
			if refused != nil {
				t.Fatal(refused)
			}
			if !slices.Equal(evicted, tt.evicted) {
				t.Errorf("%v are evicted, want %v", evicted, tt.evicted)
			}
			checkRolesOf(t, r, tt.want)
		})
	}
}

func TestRegistryPromote(t *testing.T) {
	limits := config.Model{AutoPromoteFirst: true, MaxChallengers: 2, MaxArchived: 10}
	r, now := registryOf(t, &limits, "v1", "v2", "v3")
	if _, refused := r.promote("v2", hashA, &limits, now); refused != nil {
		t.Fatal(refused)
	}
	checkRolesOf(t, r, "v1:archived v2:champion v3:challenger champion=v2 previous=v1")

	// The way back, twice: the two change places.
	for _, want := range []string{
		"v1:champion v2:archived v3:challenger champion=v1 previous=v2",
		"v1:archived v2:champion v3:challenger champion=v2 previous=v1",
	} {
		now = now.Add(time.Minute)
		if _, refused := r.promote(r.Previous, hashA, &limits, now); refused != nil {
			t.Fatal(refused)
		}
		checkRolesOf(t, r, want)
		if v := r.find(r.Champion); !v.PromotedAt.Equal(now) || !v.ArchivedAt.IsZero() {
			t.Errorf("the champion is promoted at %v and archived at %v, want %v and never", v.PromotedAt, v.ArchivedAt, now)
		}
	}
}

func TestRegistry_refusals(t *testing.T) {
	limits := config.Model{AutoPromoteFirst: true, MaxChallengers: 2, MaxArchived: 0}
	r, now := registryOf(t, &limits, "v1", "v2", "v3")
	if _, refused := r.promote("v2", hashA, &limits, now); refused != nil {
		t.Fatal(refused)
	}
	before := rolesOf(r)
	for _, tt := range []struct {
		name string
		do   func() ([]string, error)
		want string
	}{
		{"promote a stranger", func() ([]string, error) { return r.promote("v9", hashA, &limits, now) }, "no such version"},
		{"promote the champion", func() ([]string, error) { return r.promote("v2", hashA, &limits, now) }, "the champion already"},
		{"promote a version of other features", func() ([]string, error) { return r.promote("v3", hashB, &limits, now) }, "other features"},
		{"archive a stranger", func() ([]string, error) { return r.retire("v9", &limits, now) }, "no such version"},
		{"archive the champion", func() ([]string, error) { return r.retire("v2", &limits, now) }, "is the champion"},
		{"archive the archived", func() ([]string, error) { return r.retire("v1", &limits, now) }, "in the archive already"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if evicted, refused := tt.do(); refused == nil || !strings.Contains(refused.Error(), tt.want) || evicted != nil {
				t.Errorf("the refusal is %v with %v evicted, want it to hold %q", refused, evicted, tt.want)
			}
			if got := rolesOf(r); got != before {
				t.Errorf("a refusal has changed the registry to %s", got)
			}
		})
	}
}

// The version registered first left the place of the champion last, so by the time of
// the registration it would go first, and by the time of the archive last.
func TestRegistryEvict_byTimeOfArchive(t *testing.T) {
	limits := config.Model{AutoPromoteFirst: true, MaxChallengers: 1, MaxArchived: 10}
	r, now := registryOf(t, &limits, "v1", "v2", "v3", "v4", "v5")
	checkRolesOf(t, r, "v1:champion v2:archived v3:archived v4:archived v5:challenger champion=v1 previous=")
	for _, version := range []string{"v5", "v2"} {
		now = now.Add(time.Minute)
		if _, refused := r.promote(version, hashA, &limits, now); refused != nil {
			t.Fatal(refused)
		}
	}
	checkRolesOf(t, r, "v1:archived v2:champion v3:archived v4:archived v5:archived champion=v2 previous=v5")

	limits.MaxArchived = 2
	evicted, refused := r.register(Version{Version: "v6", Algo: "gbdt", SchemaHash: hashA}, &limits, now)
	if refused != nil || evicted != nil {
		t.Fatalf("a registration that archives nothing evicted %v with the refusal %v", evicted, refused)
	}
	evicted, refused = r.retire("v6", &limits, now.Add(time.Minute))
	if refused != nil {
		t.Fatal(refused)
	}
	if want := []string{"v3", "v4", "v1"}; !slices.Equal(evicted, want) {
		t.Errorf("%v are evicted, want %v", evicted, want)
	}
	checkRolesOf(t, r, "v2:champion v5:archived v6:archived champion=v2 previous=v5")
}

func TestRegistryEvict_keepsPrevious(t *testing.T) {
	limits := config.Model{AutoPromoteFirst: true, MaxChallengers: 2, MaxArchived: 1}
	r, now := registryOf(t, &limits, "v1", "v2", "v3")
	if _, refused := r.promote("v2", hashA, &limits, now); refused != nil {
		t.Fatal(refused)
	}
	// v1 went first, but it is the way back: v3 goes though it has only come.
	evicted, refused := r.retire("v3", &limits, now.Add(time.Minute))
	if refused != nil {
		t.Fatal(refused)
	}
	if !slices.Equal(evicted, []string{"v3"}) {
		t.Errorf("%v are evicted, want v3", evicted)
	}
	checkRolesOf(t, r, "v1:archived v2:champion champion=v2 previous=v1")
}

// Whatever the operations are and however the clock goes, the registry keeps its rules
// and reads back the same.
func TestRegistry_anyOperations(t *testing.T) {
	random := newRandom(3)
	for round := range 200 {
		limits := config.Model{AutoPromoteFirst: random.IntN(2) == 0, MaxChallengers: random.IntN(4), MaxArchived: random.IntN(4)}
		r, now := &Registry{}, serverTime
		for step := range 60 {
			now = now.Add(time.Duration(random.IntN(5)-1) * time.Minute)
			before, archivedBefore := r.clone(), len(r.inRole(RoleArchived))
			var evicted []string
			var refused error
			version := fmt.Sprintf("v%d", random.IntN(step+1))
			switch random.IntN(3) {
			case 0:
				evicted, refused = r.register(Version{Version: fmt.Sprintf("v%d", step), Algo: "gbdt", SchemaHash: hashA}, &limits, now)
			case 1:
				evicted, refused = r.promote(version, hashA, &limits, now)
			case 2:
				evicted, refused = r.retire(version, &limits, now)
			}
			if refused != nil && rolesOf(r) != rolesOf(before) {
				t.Fatalf("round %d: a refusal has changed %s to %s", round, rolesOf(before), rolesOf(r))
			}
			archived, challengers := len(r.inRole(RoleArchived)), len(r.inRole(RoleChallenger))
			// The previous champion may be one over the limit.
			if archived > max(limits.MaxArchived, archivedBefore, 1) || challengers > limits.MaxChallengers {
				t.Fatalf("round %d: %s is over the limits %+v", round, rolesOf(r), limits)
			}
			for _, name := range evicted {
				if r.has(name) || name == r.Previous || name == r.Champion {
					t.Fatalf("round %d: %s is evicted from %s", round, name, rolesOf(r))
				}
			}
			encoded, err := encodeRegistry("user-orders", r)
			if err != nil {
				t.Fatal(err)
			}
			back, err := decodeRegistry(encoded, "user-orders")
			if err != nil {
				t.Fatalf("round %d: %s does not read back: %v", round, rolesOf(r), err)
			}
			if rolesOf(back) != rolesOf(r) {
				t.Fatalf("round %d: %s came back as %s", round, rolesOf(r), rolesOf(back))
			}
		}
	}
}
