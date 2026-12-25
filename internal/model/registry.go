package model

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/MoloF/unifraud/internal/config"
	"github.com/MoloF/unifraud/internal/event"
	"github.com/MoloF/unifraud/internal/store"
)

// The roles of a version.
const (
	RoleChampion   = "champion"
	RoleChallenger = "challenger"
	RoleArchived   = "archived"
)

// The ways a pass of training ends.
const (
	StatusDone    = "done"
	StatusSkipped = "skipped"
	StatusFailed  = "failed"
)

// Registry are the versions of the models of a pipeline and their roles.
type Registry struct {
	// Champion is the version whose score counts, and Previous the one before it.
	// Either may be empty.
	Champion, Previous string
	// Versions are in the order they were registered in.
	Versions []Version
	// LastTrain is nil until the first pass of training.
	LastTrain *LastTrain
}

// Version is a version of the registry. The times are of the clock of the server,
// in UTC and with milliseconds.
type Version struct {
	Version    string
	Algo       string
	Role       string
	SchemaHash string

	RegisteredAt time.Time
	// PromotedAt is the last time the version became the champion, ArchivedAt the
	// time it went to the archive, for a version that is there. Zero means none.
	PromotedAt, ArchivedAt time.Time

	// Scored is the number of vectors the version gave a score for, AboveFlag and
	// AboveAct are those whose score reached the thresholds of the policy.
	Scored, AboveFlag, AboveAct int64
}

// LastTrain is how the last pass of training ended.
type LastTrain struct {
	Status string
	// Version is what the pass has made, for StatusDone; Reason says why there is
	// none, for the others.
	Version, Reason string
	At              time.Time
}

func (r *Registry) clone() *Registry {
	other := *r
	other.Versions = slices.Clone(r.Versions)
	return &other
}

// find returns the version by its name, or nil. The pointer holds until versions
// come or go.
func (r *Registry) find(version string) *Version {
	for i := range r.Versions {
		if r.Versions[i].Version == version {
			return &r.Versions[i]
		}
	}
	return nil
}

func (r *Registry) has(version string) bool {
	return r.find(version) != nil
}

// inRole returns the names of the versions of a role, from the one registered
// first to the one registered last.
func (r *Registry) inRole(role string) []string {
	var found []*Version
	for i := range r.Versions {
		if r.Versions[i].Role == role {
			found = append(found, &r.Versions[i])
		}
	}
	slices.SortStableFunc(found, func(a, b *Version) int { return a.RegisteredAt.Compare(b.RegisteredAt) })
	names := make([]string, len(found))
	for i, v := range found {
		names[i] = v.Version
	}
	return names
}

// The three changes below are refused with an error, and then nothing is changed.
// A change that sends a version to the archive also removes the versions over the
// limit of the archive, and returns their names.

// register adds a new version. It becomes the champion when there is none and the
// first model needs nobody's word, and a challenger otherwise. The challengers
// make room for it from the oldest one on.
func (r *Registry) register(v Version, limits *config.Model, now time.Time) (evicted []string, refused error) {
	if r.has(v.Version) {
		return nil, errors.New("the pipeline has this version already")
	}
	v.RegisteredAt = now
	if r.Champion == "" && limits.AutoPromoteFirst {
		v.Role, v.PromotedAt = RoleChampion, now
		r.Champion = v.Version
		r.Versions = append(r.Versions, v)
		return nil, nil
	}
	archived := false
	challengers := r.inRole(RoleChallenger)
	for len(challengers) > 0 && len(challengers) >= limits.MaxChallengers {
		r.find(challengers[0]).archive(now)
		challengers = challengers[1:]
		archived = true
	}
	v.Role = RoleChallenger
	if limits.MaxChallengers == 0 {
		v.archive(now)
		archived = true
	}
	r.Versions = append(r.Versions, v)
	if !archived {
		return nil, nil
	}
	return r.evict(limits.MaxArchived), nil
}

func (v *Version) archive(now time.Time) {
	v.Role, v.ArchivedAt = RoleArchived, now
}

// promote makes a challenger or an archived version the champion. The one before
// goes to the archive and can come back the same way.
func (r *Registry) promote(version, schemaHash string, limits *config.Model, now time.Time) (evicted []string, refused error) {
	v := r.find(version)
	switch {
	case v == nil:
		return nil, errNoVersion
	case v.Role == RoleChampion:
		return nil, errors.New("the version is the champion already")
	case v.SchemaHash != schemaHash:
		return nil, errOtherSchema
	}
	old := r.find(r.Champion)
	v.Role, v.PromotedAt, v.ArchivedAt = RoleChampion, now, time.Time{}
	r.Champion = version
	if old == nil {
		return nil, nil
	}
	old.archive(now)
	r.Previous = old.Version
	return r.evict(limits.MaxArchived), nil
}

var (
	errNoVersion   = errors.New("the pipeline has no such version")
	errOtherSchema = errors.New("the version was made for other features than the pipeline has now")
)

// retire sends a challenger to the archive.
func (r *Registry) retire(version string, limits *config.Model, now time.Time) (evicted []string, refused error) {
	v := r.find(version)
	switch {
	case v == nil:
		return nil, errNoVersion
	case v.Role == RoleChampion:
		return nil, errors.New("the version is the champion: it goes when another one takes its place")
	case v.Role == RoleArchived:
		return nil, errors.New("the version is in the archive already")
	}
	v.archive(now)
	return r.evict(limits.MaxArchived), nil
}

// evict removes the archived versions over the limit, the one archived first
// before the others, and returns their names. The previous champion counts and
// stays: it is the way back.
func (r *Registry) evict(maxArchived int) []string {
	archived := 0
	for i := range r.Versions {
		if r.Versions[i].Role == RoleArchived {
			archived++
		}
	}
	var gone []string
	for ; archived > maxArchived; archived-- {
		first := -1
		for i := range r.Versions {
			v := &r.Versions[i]
			if v.Role != RoleArchived || v.Version == r.Previous {
				continue
			}
			if first < 0 || v.ArchivedAt.Before(r.Versions[first].ArchivedAt) {
				first = i
			}
		}
		if first < 0 {
			break
		}
		gone = append(gone, r.Versions[first].Version)
		r.Versions = slices.Delete(r.Versions, first, first+1)
	}
	return gone
}

const registryVersion = 1

// registryValue is the value of the storage. The pointers let the reader tell a
// field that is not there from a zero.
type registryValue struct {
	V         int             `json:"v"`
	Pipeline  *string         `json:"pipeline"`
	Champion  *string         `json:"champion,omitempty"`
	Previous  *string         `json:"previous,omitempty"`
	Versions  *[]versionValue `json:"versions"`
	LastTrain *lastTrainValue `json:"last_train,omitempty"`
}

type versionValue struct {
	Version      *string `json:"version"`
	Algo         *string `json:"algo"`
	Role         *string `json:"role"`
	SchemaHash   *string `json:"schema_hash"`
	RegisteredAt *string `json:"registered_at"`
	PromotedAt   *string `json:"promoted_at,omitempty"`
	ArchivedAt   *string `json:"archived_at,omitempty"`
	Scored       *int64  `json:"scored"`
	AboveFlag    *int64  `json:"above_flag"`
	AboveAct     *int64  `json:"above_act"`
}

type lastTrainValue struct {
	Status  *string `json:"status"`
	Version *string `json:"version,omitempty"`
	Reason  *string `json:"reason,omitempty"`
	At      *string `json:"at"`
}

func registryKey(pipeline string) []byte {
	return store.Key(store.PrefixRegistry, pipeline)
}

func encodeRegistry(pipeline string, r *Registry) ([]byte, error) {
	versions := make([]versionValue, len(r.Versions))
	for i := range r.Versions {
		v := &r.Versions[i]
		versions[i] = versionValue{
			Version: &v.Version, Algo: &v.Algo, Role: &v.Role, SchemaHash: &v.SchemaHash,
			RegisteredAt: timeText(v.RegisteredAt), PromotedAt: timeText(v.PromotedAt), ArchivedAt: timeText(v.ArchivedAt),
			Scored: &v.Scored, AboveFlag: &v.AboveFlag, AboveAct: &v.AboveAct,
		}
	}
	value := registryValue{
		V: registryVersion, Pipeline: &pipeline, Champion: textOrNil(r.Champion), Previous: textOrNil(r.Previous), Versions: &versions,
	}
	if last := r.LastTrain; last != nil {
		value.LastTrain = &lastTrainValue{
			Status: &last.Status, Version: textOrNil(last.Version), Reason: textOrNil(last.Reason), At: timeText(last.At),
		}
	}
	return store.EncodeJSON(value)
}

func textOrNil(text string) *string {
	if text == "" {
		return nil
	}
	return &text
}

func timeText(t time.Time) *string {
	if t.IsZero() {
		return nil
	}
	text := t.UTC().Format(event.TimeLayout)
	return &text
}

// ReadRegistry returns the registry of a pipeline, an empty one when the storage
// has none. An error names the key; store.ErrGet in it tells that the storage has
// failed.
func ReadRegistry(ctx context.Context, s store.Store, pipeline string) (*Registry, error) {
	key := registryKey(pipeline)
	encoded, found, err := s.Get(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w: %w", key, store.ErrGet, err)
	}
	if !found {
		return &Registry{}, nil
	}
	registry, err := decodeRegistry(encoded, pipeline)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", key, err)
	}
	return registry, nil
}

func decodeRegistry(encoded []byte, pipeline string) (*Registry, error) {
	var value registryValue
	if err := store.DecodeVersionedJSON(encoded, registryVersion, &value); err != nil {
		return nil, err
	}
	if value.Pipeline == nil || value.Versions == nil {
		return nil, errFieldMissing
	}
	if *value.Pipeline != pipeline {
		return nil, errors.New("the value is of another pipeline")
	}
	registry := &Registry{}
	for i := range *value.Versions {
		v, err := (*value.Versions)[i].decode()
		if err != nil {
			return nil, fmt.Errorf("version %d: %w", i, err)
		}
		if registry.has(v.Version) {
			return nil, fmt.Errorf("version %d: it is there twice", i)
		}
		registry.Versions = append(registry.Versions, v)
	}
	if err := registry.decodeRoles(&value); err != nil {
		return nil, err
	}
	if value.LastTrain != nil {
		last, err := value.LastTrain.decode()
		if err != nil {
			return nil, fmt.Errorf("last_train: %w", err)
		}
		registry.LastTrain = last
	}
	return registry, nil
}

// decodeRoles reads the champion and the previous one, which must agree with the
// roles of the versions.
func (r *Registry) decodeRoles(value *registryValue) error {
	champions := r.inRole(RoleChampion)
	switch {
	case value.Champion == nil && len(champions) > 0:
		return errors.New("a version is the champion, and the field champion is missing")
	case value.Champion != nil && (len(champions) != 1 || champions[0] != *value.Champion):
		return errors.New("the field champion does not name the only version of this role")
	}
	if value.Champion != nil {
		r.Champion = *value.Champion
	}
	if value.Previous != nil {
		previous := r.find(*value.Previous)
		if previous == nil || previous.Role != RoleArchived {
			return errors.New("the field previous does not name an archived version")
		}
		r.Previous = *value.Previous
	}
	return nil
}

func (value *versionValue) decode() (Version, error) {
	if value.Version == nil || value.Algo == nil || value.Role == nil || value.SchemaHash == nil || value.RegisteredAt == nil ||
		value.Scored == nil || value.AboveFlag == nil || value.AboveAct == nil {
		return Version{}, errFieldMissing
	}
	v := Version{
		Version: *value.Version, Algo: *value.Algo, Role: *value.Role, SchemaHash: *value.SchemaHash,
		Scored: *value.Scored, AboveFlag: *value.AboveFlag, AboveAct: *value.AboveAct,
	}
	switch {
	case !versionPattern.MatchString(v.Version):
		return Version{}, errors.New("the name of the version has a wrong form")
	case !slices.Contains(bundleAlgorithms, v.Algo):
		return Version{}, errors.New("the algorithm is not a known one")
	case v.Role != RoleChampion && v.Role != RoleChallenger && v.Role != RoleArchived:
		return Version{}, errors.New("the role is not a known one")
	case v.SchemaHash == "":
		return Version{}, errors.New("the hash of the schema is empty")
	case v.Scored < 0 || v.AboveFlag < 0 || v.AboveAct < 0:
		return Version{}, errors.New("a counter is below zero")
	case (v.Role == RoleArchived) != (value.ArchivedAt != nil):
		return Version{}, errors.New("the field archived_at does not agree with the role")
	}
	for _, field := range []struct {
		from *string
		to   *time.Time
	}{{value.RegisteredAt, &v.RegisteredAt}, {value.PromotedAt, &v.PromotedAt}, {value.ArchivedAt, &v.ArchivedAt}} {
		if field.from == nil {
			continue
		}
		t, err := readTime(*field.from)
		if err != nil {
			return Version{}, err
		}
		*field.to = t
	}
	return v, nil
}

func (value *lastTrainValue) decode() (*LastTrain, error) {
	if value.Status == nil || value.At == nil {
		return nil, errFieldMissing
	}
	last := &LastTrain{Status: *value.Status}
	var given *string
	switch last.Status {
	case StatusDone:
		if value.Reason != nil {
			return nil, errors.New("a pass that is done has a reason")
		}
		given = value.Version
	case StatusSkipped, StatusFailed:
		if value.Version != nil {
			return nil, errors.New("a pass without a result has a version")
		}
		given = value.Reason
	default:
		return nil, errors.New("the status is not a known one")
	}
	if given == nil || *given == "" {
		return nil, errFieldMissing
	}
	if last.Status == StatusDone {
		last.Version = *given
	} else {
		last.Reason = *given
	}
	at, err := readTime(*value.At)
	if err != nil {
		return nil, err
	}
	last.At = at
	return last, nil
}

var errFieldMissing = errors.New("the value has a field missing")

// readTime reads a time in the only form the engine writes one.
func readTime(text string) (time.Time, error) {
	t, err := time.Parse(event.TimeLayout, text)
	if err != nil || t.UTC().Format(event.TimeLayout) != text {
		return time.Time{}, errors.New("a time has a wrong form")
	}
	return t.UTC(), nil
}
