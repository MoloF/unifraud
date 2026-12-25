package gbdt

import (
	"math/rand/v2"
	"runtime"
	"testing"
	"time"
)

// trainingBudget is the most a training of the benchmark may take on one core.
const trainingBudget = 10 * time.Second

// BenchmarkTrain trains a model with the default parameters on 100000 rows of
// 30 features on one core, the collector of garbage included. There is no
// validation set, so nothing stops the training before the last tree.
func BenchmarkTrain(b *testing.B) {
	cores := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(cores)
	train := noisySet(rand.New(rand.NewPCG(9, 0)), 100_000, 30)
	b.ReportAllocs()
	leaves := 0
	for b.Loop() {
		model, _, err := Train(b.Context(), train, Set{}, usual)
		if err != nil {
			b.Fatal(err)
		}
		if len(model.Trees) != usual.Trees {
			b.Fatalf("%d trees, want %d", len(model.Trees), usual.Trees)
		}
		leaves = 0
		for _, tree := range model.Trees {
			leaves += (len(tree.Feature) + 1) / 2
		}
	}
	// Trees that stopped growing early would make the training look fast.
	b.ReportMetric(float64(leaves)/float64(usual.Trees), "leaves/tree")
	if took := b.Elapsed() / time.Duration(b.N); took > trainingBudget {
		b.Errorf("a training takes %v, the budget is %v", took, trainingBudget)
	}
}

// noisySet is rows whose label depends on several features at once and partly
// on chance, about one positive row in ten.
func noisySet(rng *rand.Rand, count, features int) Set {
	set := Set{Rows: make([][]float64, count), Positive: make([]bool, count)}
	for i := range set.Rows {
		row := make([]float64, features)
		for feature := range row {
			row[feature] = rng.NormFloat64()
		}
		set.Rows[i] = row
		set.Positive[i] = row[0]*row[1]+row[2]+rng.NormFloat64() > 2.2
	}
	return set
}

func BenchmarkModelScore(b *testing.B) {
	model, rows := trained(b)
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		model.Score(rows[i%len(rows)])
		i++
	}
}
