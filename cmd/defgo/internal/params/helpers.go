package params

import "slices"

type HelperID string

const (
	HelperSerializeSimpleParam      HelperID = "serializeSimpleParam"
	HelperSerializeLabelParam       HelperID = "serializeLabelParam"
	HelperSerializeMatrixParam      HelperID = "serializeMatrixParam"
	HelperAppendFormQuery           HelperID = "appendFormQuery"
	HelperAppendSpaceDelimitedQuery HelperID = "appendSpaceDelimitedQuery"
	HelperAppendPipeDelimitedQuery  HelperID = "appendPipeDelimitedQuery"
	HelperAppendDeepObjectQuery     HelperID = "appendDeepObjectQuery"
	HelperAppendJSONQuery           HelperID = "appendJSONQuery"
	HelperAppendDelimited           HelperID = "appendDelimited"
	HelperIsParamRecord             HelperID = "isParamRecord"
	HelperStringifyParam            HelperID = "stringifyParam"
)

type UtilHelperSpec struct {
	ID           HelperID
	Dependencies []HelperID
}

var helperDependencies = map[HelperID][]HelperID{
	HelperSerializeSimpleParam:      {HelperIsParamRecord, HelperStringifyParam},
	HelperSerializeLabelParam:       {HelperSerializeSimpleParam},
	HelperSerializeMatrixParam:      {HelperIsParamRecord, HelperStringifyParam},
	HelperAppendFormQuery:           {HelperIsParamRecord, HelperStringifyParam},
	HelperAppendSpaceDelimitedQuery: {HelperAppendDelimited},
	HelperAppendPipeDelimitedQuery:  {HelperAppendDelimited},
	HelperAppendDeepObjectQuery:     {HelperIsParamRecord, HelperStringifyParam},
	HelperAppendJSONQuery:           {},
	HelperAppendDelimited:           {HelperStringifyParam},
	HelperIsParamRecord:             {}, HelperStringifyParam: {},
}

func CollectBundleHelpers(plans []*BuilderPlan) []HelperID {
	used := map[HelperID]bool{}
	for _, p := range plans {
		if p == nil {
			continue
		}
		for _, v := range p.PathParams {
			if v.NeedsSerializer {
				switch v.Style {
				case "simple":
					used[HelperSerializeSimpleParam] = true
				case "label":
					used[HelperSerializeLabelParam] = true
				case "matrix":
					used[HelperSerializeMatrixParam] = true
				}
			}
		}
		for _, v := range p.Headers {
			if v.NeedsSerializer {
				used[HelperSerializeSimpleParam] = true
			}
		}
		for _, v := range p.QueryFields {
			if v.NeedsSerializer {
				switch v.Style {
				case "form":
					used[HelperAppendFormQuery] = true
				case "spaceDelimited":
					used[HelperAppendSpaceDelimitedQuery] = true
				case "pipeDelimited":
					used[HelperAppendPipeDelimitedQuery] = true
				case "tabDelimited":
					used[HelperAppendDelimited] = true
				case "deepObject":
					used[HelperAppendDeepObjectQuery] = true
				case "json":
					used[HelperAppendJSONQuery] = true
				}
			}
		}
	}
	ids := []HelperID{}
	for id := range used {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}
func ResolveHelperClosure(used []HelperID) []UtilHelperSpec {
	ids := slices.Clone(used)
	slices.Sort(ids)
	out := []UtilHelperSpec{}
	seen := map[HelperID]bool{}
	var visit func(HelperID)
	visit = func(id HelperID) {
		if seen[id] {
			return
		}
		seen[id] = true
		deps, ok := helperDependencies[id]
		if !ok {
			return
		}
		for _, dep := range deps {
			visit(dep)
		}
		out = append(out, UtilHelperSpec{ID: id, Dependencies: slices.Clone(deps)})
	}
	for _, id := range ids {
		visit(id)
	}
	return out
}
