package gbdt

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
)

// Params are the parameters of the training. They come from a checked config
// and have no defaults here.
type Params struct {
	// Trees is the most trees a model may have.
	Trees int
	Depth int
	// LearningRate is the share of its best step a tree makes.
	LearningRate float64
	// MinLeaf is the fewest rows a leaf may have.
	MinLeaf int
	// Lambda pulls the values of the leaves to zero.
	Lambda float64
	// Subsample and Colsample are the shares of the rows and of the features a
	// tree sees, rounded up.
	Subsample float64
	Colsample float64
	// Bins is the most bins the values of a feature are put into.
	Bins int
	// MaxPosWeight is the ceiling of the weight of a positive row.
	MaxPosWeight float64
	// EarlyStop is the number of trees in a row that may bring nothing on the
	// validation set before the training stops.
	EarlyStop int
	// Seed starts the random numbers: the same rows and the same seed give the
	// same model.
	Seed int
	// MaxNodes is the most nodes the trees may have together; 0 sets no limit. A
	// bigger model is an error: without the limit the number of trees alone could
	// ask for more memory than there is.
	MaxNodes int
}

// Set is labeled rows: Positive[i] is the label of Rows[i].
type Set struct {
	Rows     [][]float64
	Positive []bool
}

// Train builds a model on the training set. With a validation set the model
// ends at the tree that had the lowest loss on it; an empty one builds all the
// trees. The second result is the importance of the features: the share of the
// gain each of them brought to the trees of the model, all zeros when no tree
// has a cut.
//
// It runs in the goroutine of the caller, looks at the context before every
// tree and keeps no reference to the sets.
func Train(ctx context.Context, train, valid Set, params Params) (*Model, []float64, error) {
	if err := check(train, valid); err != nil {
		return nil, nil, fmt.Errorf("train gradient boosting: %w", err)
	}
	positives := 0
	for _, is := range train.Positive {
		if is {
			positives++
		}
	}
	negatives := len(train.Positive) - positives
	if positives == 0 || negatives == 0 {
		return nil, nil, fmt.Errorf("train gradient boosting: %d positive and %d negative rows, want both", positives, negatives)
	}
	// Without the weight a rare outcome is an error too small to correct. The
	// ceiling keeps a handful of rows from outweighing all the others.
	weight := min(float64(negatives)/float64(positives), params.MaxPosWeight)

	features := len(train.Rows[0])
	columns := newColumns(train.Rows, params.Bins)
	mostBins := 0
	for i := range columns {
		mostBins = max(mostBins, len(columns[i].cuts)+1)
	}
	grower := &grower{
		params:    params,
		columns:   columns,
		grad:      make([]float64, len(train.Rows)),
		hess:      make([]float64, len(train.Rows)),
		histogram: make([]sums, mostBins),
	}
	model := &Model{Objective: Logloss, Base: math.Log(weight * float64(positives) / float64(negatives))}
	trainSums := slices.Repeat([]float64{model.Base}, len(train.Rows))
	validSums := slices.Repeat([]float64{model.Base}, len(valid.Rows))
	rng := rand.New(rand.NewPCG(uint64(params.Seed), 0))
	var gains [][]float64
	best, lowest, nodes := 0, 0.0, 0
	for tree := range params.Trees {
		if err := ctx.Err(); err != nil {
			return nil, nil, fmt.Errorf("train gradient boosting: %w", err)
		}
		derive(train.Positive, trainSums, weight, grower.grad, grower.hess)
		grown, gain := grower.grow(pick(rng, len(train.Rows), params.Subsample), pick(rng, features, params.Colsample))
		model.Trees, gains = append(model.Trees, grown), append(gains, gain)
		nodes += len(grown.Feature)
		if params.MaxNodes > 0 && nodes > params.MaxNodes {
			return nil, nil, fmt.Errorf("train gradient boosting: the first %d trees of %d have more than %d nodes", tree+1, params.Trees, params.MaxNodes)
		}
		addTree(&grown, train.Rows, trainSums)
		if len(valid.Rows) == 0 {
			continue
		}
		addTree(&grown, valid.Rows, validSums)
		loss := totalLoss(valid.Positive, validSums, weight)
		if tree == 0 || loss < lowest {
			best, lowest = tree+1, loss
		} else if tree+1-best >= params.EarlyStop {
			break
		}
	}
	if len(valid.Rows) > 0 {
		model.Trees = slices.Delete(model.Trees, best, len(model.Trees))
		gains = gains[:best]
	}
	return model, importance(gains, features), nil
}

func check(train, valid Set) error {
	if len(train.Rows) < 2 {
		return fmt.Errorf("%d training rows, want 2 or more", len(train.Rows))
	}
	features := len(train.Rows[0])
	if err := train.check(features); err != nil {
		return fmt.Errorf("training set: %w", err)
	}
	if err := valid.check(features); err != nil {
		return fmt.Errorf("validation set: %w", err)
	}
	return nil
}

func (s Set) check(features int) error {
	if len(s.Rows) != len(s.Positive) {
		return fmt.Errorf("%d rows and %d labels", len(s.Rows), len(s.Positive))
	}
	for i, row := range s.Rows {
		if len(row) != features {
			return fmt.Errorf("row %d has %d features, want %d", i, len(row), features)
		}
		for feature, value := range row {
			if !finite(value) {
				return fmt.Errorf("row %d: feature %d is not a finite number", i, feature)
			}
		}
	}
	return nil
}

// pick takes a random share of the numbers from 0 to count-1 without
// replacement, rounded up, in ascending order: any set of this size is as
// likely as any other.
func pick(rng *rand.Rand, count int, share float64) []int32 {
	size := int(math.Ceil(share * float64(count)))
	picked := make([]int32, 0, size)
	for i := range count {
		if rng.IntN(count-i) < size-len(picked) {
			picked = append(picked, int32(i))
		}
	}
	return picked
}

// derive counts the derivatives of the loss of every row by its sum of trees.
func derive(positive []bool, logOdds []float64, weight float64, grad, hess []float64) {
	for i, is := range positive {
		p := probability(logOdds[i])
		if is {
			grad[i], hess[i] = weight*(p-1), weight*p*(1-p)
		} else {
			grad[i], hess[i] = p, p*(1-p)
		}
	}
}

func addTree(tree *Tree, rows [][]float64, logOdds []float64) {
	for i, row := range rows {
		logOdds[i] += tree.leaf(row)
	}
}

// totalLoss is the loss the trees lower, the weight of the positive rows
// included: a loss without it would count against the trees the very thing the
// weight asks of them.
func totalLoss(positive []bool, logOdds []float64, weight float64) float64 {
	total := 0.0
	for i, is := range positive {
		// The loss is ln(1 + e^against), and against is how far the model leans
		// to the wrong answer. The largest exponent is taken out of the
		// logarithm, so the loss stays finite however sure the model is.
		against, rowWeight := logOdds[i], 1.0
		if is {
			against, rowWeight = -logOdds[i], weight
		}
		total += rowWeight * (max(against, 0) + math.Log1p(math.Exp(-math.Abs(against))))
	}
	return total
}

// importance is the share of every feature in the gain of the trees.
func importance(gains [][]float64, features int) []float64 {
	shares := make([]float64, features)
	total := 0.0
	for _, tree := range gains {
		for feature, gain := range tree {
			shares[feature] += gain
			total += gain
		}
	}
	if total == 0 {
		return shares
	}
	for feature := range shares {
		shares[feature] /= total
	}
	return shares
}
