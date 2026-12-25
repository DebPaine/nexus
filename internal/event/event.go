package event

type RawEvent struct {
	Id        string `json:"id"`
	Type      string `json:"type"`
	Timestamp string `json:"timestamp"`
}

func (e *RawEvent) Valid() bool {
	// TODO: add validation checks
	return e.Id != "" && e.Type != "" && e.Timestamp != ""
}

type EnrichedEvent struct {
	RawEvent
	Metadata string `json:"metadata"`
}
