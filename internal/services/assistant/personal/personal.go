// Package personal identifies reusable preferences in the user's own words.
// Authorization, source validity, persistence and prompt budgets belong to Assistant.
package personal

// Intent describes one turn. A correction can forget the old key immediately
// while committing its replacement only after a successful answer.
type Intent struct {
	Recall  bool
	Topics  []string
	Facts   []Fact
	Forget  []string // "*" or whole dot-separated prefixes of Key
	Skip    bool
	Extract bool
	Clarify bool
}

type Fact struct {
	Topic, Key, Text string
}

type Candidate struct {
	Fact
	ID         string
	UpdatedAt  int64
	Similarity float64 // cosine, zero when no vector result is available
}

// Extraction is untrusted model output. Evidence must quote one complete user sentence.
type Extraction struct {
	Topic     string `json:"topic"`
	Key       string `json:"key"`
	Value     string `json:"value"`
	Condition string `json:"condition"`
	Evidence  string `json:"evidence"`
	Stable    bool   `json:"stable"`
}
