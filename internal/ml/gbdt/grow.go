package gbdt

// sums are the totals of a group of rows.
type sums struct {
	// grad and hess are the first and the second derivative of the loss.
	grad, hess float64
	rows       int
}

// split is the best cut of a node; gain is 0 when there is none.
type split struct {
	feature int
	// bin is the last bin that goes left.
	bin  uint32
	gain float64
}

// grower builds trees on one training set. Its buffers are used again by every
// tree.
type grower struct {
	params  Params
	columns []column
	// grad and hess are the derivatives of every row; the trainer renews them
	// before a tree.
	grad, hess []float64
	// histogram holds the sums of every bin of one feature in one node.
	histogram []sums
	right     []int32
}

// grow builds a tree on the given rows and features and changes the order of
// the rows: the rows of a node always lie side by side. The nodes are numbered
// as they are cut, level by level, so a child comes after its parent. The
// second result is the gain of the cuts by feature.
func (g *grower) grow(rows, features []int32) (Tree, []float64) {
	type span struct{ from, to, depth int }
	var tree Tree
	gains := make([]float64, len(g.columns))
	nodes := []span{{0, len(rows), 0}}
	for node := 0; node < len(nodes); node++ {
		from, to, depth := nodes[node].from, nodes[node].to, nodes[node].depth
		inside := rows[from:to]
		total := g.sum(inside)
		var best split
		if depth < g.params.Depth {
			best = g.bestSplit(inside, features, total)
		}
		if best.gain == 0 {
			tree.add(-1, 0, 0, 0, g.leafValue(total))
			continue
		}
		gains[best.feature] += best.gain
		cut := &g.columns[best.feature]
		middle := from + g.partition(inside, cut.bins, best.bin)
		left := len(nodes)
		nodes = append(nodes, span{from, middle, depth + 1}, span{middle, to, depth + 1})
		tree.add(best.feature, cut.cuts[best.bin], left, left+1, 0)
	}
	return tree, gains
}

func (t *Tree) add(feature int, threshold float64, left, right int, value float64) {
	t.Feature = append(t.Feature, feature)
	t.Threshold = append(t.Threshold, threshold)
	t.Left = append(t.Left, left)
	t.Right = append(t.Right, right)
	t.Value = append(t.Value, value)
}

func (g *grower) sum(rows []int32) sums {
	total := sums{rows: len(rows)}
	for _, row := range rows {
		total.grad += g.grad[row]
		total.hess += g.hess[row]
	}
	return total
}

// leafValue is the step that lowers the loss of the rows most, shortened by
// the learning rate.
func (g *grower) leafValue(total sums) float64 {
	value := -total.grad / (total.hess + g.params.Lambda) * g.params.LearningRate
	// Without lambda the rows the model is already sure of have nothing to
	// divide by: such a leaf changes nothing.
	if !finite(value) {
		return 0
	}
	return value
}

// bestSplit tries every border of bins of every given feature. Of equal gains
// the first one wins, so the choice does not depend on anything but the rows.
func (g *grower) bestSplit(rows, features []int32, total sums) split {
	var best split
	whole := g.fit(total)
	for _, feature := range features {
		column := &g.columns[feature]
		histogram := g.histogram[:len(column.cuts)+1]
		clear(histogram)
		for _, row := range rows {
			bin := &histogram[column.bins[row]]
			bin.grad += g.grad[row]
			bin.hess += g.hess[row]
			bin.rows++
		}
		var left sums
		for bin := range column.cuts {
			left.grad += histogram[bin].grad
			left.hess += histogram[bin].hess
			left.rows += histogram[bin].rows
			right := sums{total.grad - left.grad, total.hess - left.hess, total.rows - left.rows}
			if left.rows < g.params.MinLeaf || right.rows < g.params.MinLeaf {
				continue
			}
			// Without lambda a part of rows the model is already sure of has
			// nothing to divide by, and its gain is not a finite number.
			gain := (g.fit(left) + g.fit(right) - whole) / 2
			if gain > best.gain && finite(gain) {
				best = split{int(feature), uint32(bin), gain}
			}
		}
	}
	return best
}

// fit is how much a leaf of these rows lowers the loss, doubled.
func (g *grower) fit(group sums) float64 {
	return group.grad * group.grad / (group.hess + g.params.Lambda)
}

// partition moves the rows of the bins up to the last one to the front, keeps
// the order inside both parts and returns the length of the first. Rows in
// ascending order are read from memory in one direction.
func (g *grower) partition(rows []int32, bins []uint32, last uint32) int {
	right := g.right[:0]
	left := 0
	for _, row := range rows {
		if bins[row] <= last {
			rows[left] = row
			left++
		} else {
			right = append(right, row)
		}
	}
	copy(rows[left:], right)
	g.right = right
	return left
}
