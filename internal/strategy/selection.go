package strategy

// SelectFrom applies one strategy to candidates supplied by another output.
func SelectFrom(stage Stage, request Request, previous Selection) Selection {
	if !request.ReadOnly {
		if touchable, ok := stage.(interface{ Touch() }); ok {
			touchable.Touch()
		}
	}
	if len(previous.Candidates) == 0 {
		return Selection{}
	}
	selected := stage.selectFrom(request, previous.Candidates)
	if len(selected.Candidates) == 0 {
		return selected
	}
	selected.OnSuccess = chainCallback(previous.Candidates, previous.OnSuccess, selected.OnSuccess)
	selected.OnFailure = chainCallback(previous.Candidates, previous.OnFailure, selected.OnFailure)
	return selected
}

func chainCallback(previous []Candidate, prevFn, nextFn func(Candidate)) func(Candidate) {
	if prevFn == nil {
		return nextFn
	}
	return func(candidate Candidate) {
		key := candidate.Node.Key()
		for _, prev := range previous {
			if prev.Node.Key() == key {
				// The upstream callback needs the upstream strategy's membership.
				prevFn(prev)
				break
			}
		}
		if nextFn != nil {
			nextFn(candidate)
		}
	}
}
