package graphwalk

// Projection selects edge rows and the fields to return to the gateway.
type Projection struct {
	Blocks               bool // groups of up to eight weights followed by IDs
	Weight, Filter, Edge uint16
	Predicate            []byte
	Value                []byte
}

func (p Projection) Width() int {
	n := 4
	if p.Weight != 0 {
		n += 8
	}
	if p.Edge != 0 {
		n += 8
	}
	return n
}
