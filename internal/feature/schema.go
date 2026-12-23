package feature

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/MoloF/unifraud/internal/config"
)

// Schema says what every place of the vector of a pipeline means and what the
// pipeline counts it from. A model fits a pipeline only while the hashes of
// their schemas are equal.
type Schema struct {
	// Pipeline is the normalized definition of the pipeline.
	Pipeline string
	// Features are the features in the order of the vector.
	Features []Definition
	// Hash is SHA-256 of the definitions, 64 hexadecimal digits.
	Hash string
}

// Definition is a feature by its name and its normalized definition: a line
// of JSON that is the same for every way to write one meaning in a config.
type Definition struct {
	Name string
	Text string
	// Hash tells the state of the feature from the state of any other
	// definition: the first 8 bytes of SHA-256 of the name and the text.
	Hash DefinitionHash
}

// DefinitionHash is the hash of the definition of one feature.
type DefinitionHash [8]byte

// pipelineDefinition gives the keys of the definition of a pipeline their
// order.
type pipelineDefinition struct {
	EntityType *string  `json:"entity_type"`
	Key        string   `json:"key"`
	On         []string `json:"on"`
	When       *string  `json:"when"`
}

// featureDefinition gives the keys of the definition of a feature their
// order.
type featureDefinition struct {
	Agg   *string  `json:"agg"`
	Expr  *string  `json:"expr"`
	Value *string  `json:"value"`
	On    []string `json:"on"`
	When  *string  `json:"when"`
	// Window is a number of seconds, "all" or null.
	Window    any     `json:"window"`
	Width     *int64  `json:"width"`
	Default   float64 `json:"default"`
	Transform *string `json:"transform"`
}

// NewSchema builds the schema of a pipeline of a checked config.
func NewSchema(pipeline *config.Pipeline) (Schema, error) {
	text, err := normalized(pipelineDefinition{
		EntityType: textOrNull(pipeline.EntityType),
		Key:        pipeline.Key,
		On:         normalizedPatterns(pipeline.On),
		When:       expressionOrNull(pipeline.When),
	})
	if err != nil {
		return Schema{}, fmt.Errorf("definition of pipeline %s: %w", pipeline.Name, err)
	}
	schema := Schema{Pipeline: text, Features: make([]Definition, 0, len(pipeline.Features))}
	hashed := sha256.New()
	// Write of a hash never fails.
	_, _ = hashed.Write([]byte(text + "\n"))
	for i := range pipeline.Features {
		feature := &pipeline.Features[i]
		text, err := featureText(feature)
		if err != nil {
			return Schema{}, fmt.Errorf("definition of feature %s of pipeline %s: %w", feature.Name, pipeline.Name, err)
		}
		lines := []byte(feature.Name + "\n" + text + "\n")
		_, _ = hashed.Write(lines)
		definition := Definition{Name: feature.Name, Text: text}
		sum := sha256.Sum256(lines)
		copy(definition.Hash[:], sum[:])
		schema.Features = append(schema.Features, definition)
	}
	schema.Hash = hex.EncodeToString(hashed.Sum(nil))
	return schema, nil
}

func featureText(feature *config.Feature) (string, error) {
	definition := featureDefinition{
		Agg:       textOrNull(feature.Agg),
		Expr:      expressionOrNull(feature.Expr),
		Value:     expressionOrNull(feature.Value),
		When:      expressionOrNull(feature.When),
		Default:   feature.Default,
		Transform: textOrNull(feature.Transform),
	}
	if definition.Default == 0 {
		// Minus zero is written as "-0" and means the same.
		definition.Default = 0
	}
	if feature.Agg != "" {
		definition.On = normalizedPatterns(feature.On)
	}
	if feature.Window != (config.Window{}) {
		ring, err := newWindow(feature.Window, feature.Buckets)
		if err != nil {
			return "", err
		}
		if ring.all {
			definition.Window = "all"
		} else {
			definition.Window = ring.seconds
			definition.Width = &ring.width
		}
	}
	return normalized(definition)
}

// normalized writes a definition as one line of JSON without the escapes of
// HTML: ">" stays ">".
func normalized(definition any) (string, error) {
	var line bytes.Buffer
	encoder := json.NewEncoder(&line)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(definition); err != nil {
		return "", err
	}
	return strings.TrimSuffix(line.String(), "\n"), nil
}

// normalizedPatterns returns the set of patterns of event types: sorted by
// bytes, each once. No patterns mean every type.
func normalizedPatterns(patterns []string) []string {
	if len(patterns) == 0 {
		return []string{"*"}
	}
	sorted := slices.Clone(patterns)
	slices.Sort(sorted)
	return slices.Compact(sorted)
}

func textOrNull(text string) *string {
	if text == "" {
		return nil
	}
	return &text
}

// expressionOrNull takes an expression as it is written, without the leading
// "=" that changes nothing and without the spaces at its ends.
func expressionOrNull(source string) *string {
	return textOrNull(strings.TrimSpace(strings.TrimPrefix(source, "=")))
}
