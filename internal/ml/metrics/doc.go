// Package metrics measures how well scores tell positive rows from negative
// ones and holds the statistics the training and the soak run need.
//
// A value that is not defined on its input, like the precision when no row
// passed the threshold, is NaN: a zero would read as a measured failure. The
// caller leaves such a value out of its report.
//
// Spec: MEC-ALGORITHMS.
package metrics
