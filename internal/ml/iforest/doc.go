// Package iforest is the Isolation Forest: it learns what usual rows look like
// without labels and scores how unusual a row is. Random cuts part an unusual
// row from the others after a few steps, a row of a crowd after many, so the
// length of the way to a leaf is the measure.
//
// Spec: MEC-ALGORITHMS.
package iforest
