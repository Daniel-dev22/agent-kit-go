//go:build race

package journal

// raceEnabled is true under the race detector, whose instrumentation allocates on its own: allocation-count
// assertions are not valid there (TestExcludeAllDrainAllocs reads 1.01 per entry under -race and 0.009 without,
// on the committed tree as well as the edited one).
const raceEnabled = true
