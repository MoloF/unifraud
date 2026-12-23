package config

// Subscription returns what a source reads: its own topics, or, when the
// file sets none, the topics of the routes that take its records, each once
// and in the order of the routes. An item is the exact name of a topic or a
// pattern for MatchGlob.
func Subscription(source *Source, routes []Route) []string {
	if len(source.Topics) > 0 {
		return source.Topics
	}
	var topics []string
	taken := make(map[string]bool)
	for i := range routes {
		if !routes[i].TakesFrom(source.Name) {
			continue
		}
		for _, topic := range routes[i].Topics {
			if !taken[topic] {
				taken[topic] = true
				topics = append(topics, topic)
			}
		}
	}
	return topics
}

// TakesFrom reports whether the route takes the records of a source: it names
// that source or none.
func (r *Route) TakesFrom(source string) bool {
	return r.Source == "" || r.Source == source
}

// MatchGlob compares a text with a pattern, in which "*" stands for any
// characters, none of them too, and every other character for itself. Topics
// and types of events are selected with it.
func MatchGlob(pattern, text string) bool {
	// star is the place after the last "*" met, and rest is where the text
	// that "*" stands for ends. When the characters after "*" do not fit,
	// "*" takes one character more.
	star, rest := -1, 0
	p, t := 0, 0
	for t < len(text) {
		switch {
		case p < len(pattern) && pattern[p] == '*':
			p++
			star, rest = p, t
		case p < len(pattern) && pattern[p] == text[t]:
			p++
			t++
		case star >= 0:
			rest++
			p, t = star, rest
		default:
			return false
		}
	}
	for p < len(pattern) && pattern[p] == '*' {
		p++
	}
	return p == len(pattern)
}
