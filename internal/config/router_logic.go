package config

import (
	"errors"
	"fmt"

	"proxy-selector/internal/geodata"
	"proxy-selector/internal/routing"
)

type logicalRouterOptions struct {
	Conditions []*conditionFile `yaml:"conditions"`
}

func init() {
	mustRegisterLogicalRouter("and", matchAllConditions)
	mustRegisterLogicalRouter("or", matchAnyCondition)
	mustRegisterLogicalRouter("not", func(conditions []routing.Matcher, request routing.Request) bool {
		return !conditions[0](request)
	})
}

func mustRegisterLogicalRouter(name string, matches func([]routing.Matcher, routing.Request) bool) {
	err := registerRouter(name, true, func(options logicalRouterOptions) (routing.Matcher, geodata.Requirements, error) {
		if name == "not" && len(options.Conditions) != 1 {
			return nil, geodata.Requirements{}, errors.New("conditions must contain exactly one matcher")
		}
		if len(options.Conditions) == 0 {
			return nil, geodata.Requirements{}, errors.New("conditions must be a non-empty list")
		}
		var required geodata.Requirements
		conditions := make([]routing.Matcher, 0, len(options.Conditions))
		for i, condition := range options.Conditions {
			if condition == nil {
				return nil, geodata.Requirements{}, fmt.Errorf("conditions[%d] must specify a matcher", i)
			}
			conditions = append(conditions, condition.match)
			required.Add(condition.required)
		}
		return func(request routing.Request) bool { return matches(conditions, request) }, required, nil
	})
	if err != nil {
		panic(err)
	}
}

func matchAllConditions(conditions []routing.Matcher, request routing.Request) bool {
	for _, match := range conditions {
		if !match(request) {
			return false
		}
	}
	return true
}

func matchAnyCondition(conditions []routing.Matcher, request routing.Request) bool {
	for _, match := range conditions {
		if match(request) {
			return true
		}
	}
	return false
}
