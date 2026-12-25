// Package gbdt is gradient boosting of decision trees: it learns from labeled
// rows to tell the positive ones from the rest and scores a row with the
// probability that it is positive. Every tree corrects the error of the sum of
// the trees before it. The cuts are searched over histograms: the values of a
// feature are put into a few bins once, and a search of a cut costs one pass
// over the rows of a node.
//
// Spec: MEC-ALGORITHMS.
package gbdt
