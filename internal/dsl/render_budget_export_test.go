package dsl

// ComparisonTemplatesForTest is how many comparison templates are cached.
func ComparisonTemplatesForTest() int {
	compareMu.Lock()
	defer compareMu.Unlock()
	n := 0
	for _, byArity := range compareTemplates {
		n += len(byArity)
	}
	return n
}
