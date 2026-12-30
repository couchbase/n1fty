//  Copyright 2019-Present Couchbase, Inc.
//
//  Use of this software is governed by the Business Source License included
//  in the file licenses/BSL-Couchbase.txt.  As of the Change Date specified
//  in that file, in accordance with the Business Source License, use of this
//  software will be governed by the Apache License, Version 2.0, included in
//  the file licenses/APL2.txt.

package flex

import (
	"encoding/json"
	"strings"

	"github.com/blevesearch/bleve/v2/search/query"
	"github.com/couchbase/cbft"
	"github.com/couchbase/n1fty/util"
	"github.com/couchbase/query/expression"
	"github.com/couchbase/query/expression/search"
	"github.com/couchbase/query/value"
)

// FlexIndex represents the subset of a flexible index definition
// that's needed for sargable processing.  It's immutable, so it's
// safe for use with multiple, concurrent Sargable() calls.
//
// FlexIndex's Dynamic is set to true if the index definition is
// default dynamic with default_analyzer: keyword, in which case
// SupportedExprs for multiple types will be made available.
type FlexIndex struct {
	Name             string
	UUID             string
	IndexedFields    FieldInfos // Ex: "hireDate", "city", "salary".
	SortableFields   []string
	SupportedExprs   []SupportedExpr
	FieldTrackTypes  map[FieldTrack]map[string]struct{} // Ex: {"city":{{"airport":..}}}
	MultipleTypeStrs bool
	Dynamic          bool
	StoreDynamic     bool
	DocValuesDynamic bool
}

// This API interprets a search expression for the FlexIndex.
func (fi *FlexIndex) interpretSearchFunc(s *search.Search) (
	bool, FieldTracks, *FlexBuild) {
	if fi.MultipleTypeStrs {
		// Do NOT interpret a SEARCH(..) function for an FTS index that
		// has multiple type mappings (to avoid possibility of false negatives).
		return false, nil, nil
	}

	// Firstly - validate options provided within the Search expression.
	if s.Options() != nil {
		if optionsVal := s.Options().Value(); optionsVal != nil {
			for k, v := range optionsVal.Fields() {
				if k == "index" {
					vStr, ok := v.(string)
					// only string value for "index" supported for push down
					if !ok || fi.Name != vStr {
						return false, nil, nil
					}
				} else if k == "indexUUID" {
					vStr, ok := v.(string)
					// "indexUUID" to be a string
					if !ok || fi.UUID != vStr {
						return false, nil, nil
					}
				} else {
					// if other options present, do not push down SEARCH(..)
					return false, nil, nil
				}
			}
		}
	}

	// Next - look into the Query part of the search expression.
	if s.Query() == nil || s.Query().Value() == nil {
		return false, nil, nil
	}

	queryVal := s.Query().Value()
	field := util.CleanseField(s.FieldName())

	var sr *cbft.SearchRequest
	var q query.Query
	var err error
	qf, qOK := queryVal.Field("query")
	knnf, knnOK := queryVal.Field("knn")
	if (qOK && qf.Type() == value.OBJECT) || (knnOK && knnf.Type() == value.ARRAY) {
		// This is a bleve SearchRequest.
		// Continue only if it doesn't carry any other settings.
		// This is so FLEX would not have to handle various pagination
		// and timeout settings that could be provided within the
		// SEARCH function for only a part of the query.

		var qc int
		if qOK {
			qc = 1
		}

		if knnOK {
			if _, ok := queryVal.Field("knn_operator"); ok {
				if len(queryVal.Fields()) > qc+2 {
					// only query, knn and knn_operator can exist together
					return false, nil, nil
				}
			} else if len(queryVal.Fields()) > qc+1 {
				// only query and knn can exist together
				return false, nil, nil
			}
		} else if len(queryVal.Fields()) > 1 {
			return false, nil, nil
		}

		sr, q, err = util.BuildSearchRequest(field, queryVal)
		if err != nil {
			return false, nil, nil
		}
	} else {
		// This is possibly just a query.Query object/string.
		q, err = util.BuildQuery(field, queryVal)
		if err != nil {
			return false, nil, nil
		}
	}

	queryFields, err := util.FetchFieldsToSearchFromQuery(q)
	if err != nil {
		return false, nil, nil
	}

	qBytes, _ := json.Marshal(q)
	var qInterface map[string]interface{}
	_ = json.Unmarshal(qBytes, &qInterface)

	var knnInterface []interface{}
	var knnOperator string
	if sr != nil && sr.KNN != nil {
		queryFields, err = util.ExtractKNNQueryFields(sr, queryFields)
		if err != nil {
			return false, nil, nil
		}

		_ = json.Unmarshal(sr.KNN, &knnInterface)
		if sr.KNNOperator != nil {
			knnOperator = string(sr.KNNOperator)
			// Cleanse string of double quotes
			knnOperator = strings.Replace(knnOperator, "\"", "", -1)
		}
	}

	for f := range queryFields {
		// Check if the query field is either indexed or the flex index
		// is dynamic for the query to be sargable.
		if !fi.IndexedFields.Contains(f.Name, f.Type, f.Analyzer, expression.EMPTY_METRIC, f.Dims) &&
			(f.Type == "vector" || !fi.Dynamic) {
			return false, nil, nil
		}
	}

	// Search expression supported only if all fields requested
	// for are indexed within the FTS index.
	fieldTracks := FieldTracks{
		FieldTrack(s.String()): 1,
	}

	return true, fieldTracks, &FlexBuild{
		Kind:        "searchRequest",
		Data:        qInterface,
		KNNData:     knnInterface,
		KNNOperator: knnOperator,
	}
}

func (fi *FlexIndex) interpretApproxVectorDistanceExpr(
	ids Identifiers, a *expression.ApproxVectorDistance) (
	bool, FieldTracks, *FlexBuild) {
	if fi.MultipleTypeStrs {
		// Do NOT interpret a approx_vector_distance(..) function for an FTS index that
		// has multiple type mappings (to avoid any possibility of false negatives).
		return false, nil, nil
	}

	var vector interface{}
	var fieldName string
	var datatype = "vector"
	var dims int

	if queryVal := a.QueryVector().Value(); queryVal == nil {
		// no support for named parameters, as we cannot determine
		// syntax without knowing type of the value
		return false, nil, nil
	} else if queryVal.Type() == value.STRING {
		// base64 encoded vector
		vector = queryVal.Actual().(string)
		dims = -1 // skip dims check
		datatype = "vector_base64"
	} else if queryVal.Type() == value.ARRAY {
		qvArr, _ := queryVal.Actual().([]interface{})
		dims = len(qvArr)
		vector = qvArr
	} else {
		// unsupported query vector type
		return false, nil, nil
	}

	keyspace := ids[0].Name // first entry of Identifiers is always the keyspace

	fieldExpr := a.Field()
	if decodedFieldName, ok := fieldExpr.(*expression.DecodeVector); ok {
		// FTS vector_base64 fields hold only little-endian dense fp32
		if !ftsDecodeVectorFormat(decodedFieldName.Operands()) {
			return false, nil, nil
		}
		fieldExpr = decodedFieldName.Operands()[0]
	}

	// check if the field is a xattr field
	present, names := expression.XattrsNames(expression.Expressions{fieldExpr}, keyspace)
	if present && len(names) == 1 {
		fieldName = "_$xattrs." + names[0]
	} else {
		var alias string
		var err error
		alias, fieldName, err = expression.PathString(fieldExpr)
		if err != nil || alias != keyspace {
			return false, nil, nil
		}
		fieldName = util.CleanseField(fieldName)
	}

	// even vector_base64 is interpreted simply as a vector for N1QL
	if !fi.IndexedFields.Contains(fieldName, "vector", "", a.Metric(), dims) {
		return false, nil, nil
	}

	fieldTracks := FieldTracks{
		FieldTrack(fieldName): 1,
	}

	knndata := map[string]interface{}{
		"field": fieldName,
	}
	if datatype == "vector_base64" {
		knndata["vector_base64"] = vector
	} else {
		knndata["vector"] = vector
	}

	return true, fieldTracks, &FlexBuild{
		Kind: "approx_vector_distance",
		KNNData: []interface{}{
			knndata,
		},
	}
}

// Sargable() checks if expression (e) is amenable to a FlexIndex scan.
//
// When len(returned FieldTracks) > 0, then the expr tree is sargable,
// where the associated per-fieldTrack counts provide more resolution.
//
// The returned bool indicates potential false positives.
//
// The returned FlexBuild represents hierarchical, gathered state that
// can be used to formulate index scans and is meant to help avoid
// re-examinations of the expr.
//
// The FieldTypes (eFTs) represents field-type's info about the expr
// learned during recursion, and can be nil for the initial call.
//
// The algorithm tries to recursively find a subset of the expr tree
// where sub-expressions are either allowed by the SupportedExprs, or
// are intermediary AND/OR composite expressions, or are expressions
// that are filterable later for potential false-positives.
func (fi *FlexIndex) Sargable(ids Identifiers, e expression.Expression,
	requestedTypes []string, eFTs FieldTypes) (
	FieldTracks, bool, *FlexBuild, error) {
	// Check if the expression is a Search expression.
	if searchFunc, ok := e.(*search.Search); ok {
		if canDo, ft, fb := fi.interpretSearchFunc(searchFunc); canDo {
			return ft, false, fb, nil
		}
	}

	// Check if the expression is an ApproxVectorDistance expression.
	if approxVectorDistanceExpr, ok := e.(*expression.ApproxVectorDistance); ok {
		if canDo, ft, fb := fi.interpretApproxVectorDistanceExpr(ids, approxVectorDistanceExpr); canDo {
			return ft, false, fb, nil
		}
	}

	// Check if matches one of the supported expressions.
	for _, se := range fi.SupportedExprs {
		matches, ft, needsFiltering, fb, err := se.Supports(fi, ids, e, requestedTypes, eFTs)
		if err != nil || matches {
			return ft, needsFiltering, fb, err
		}
	}

	// When not an explicitly supported expr, it might be a combination expr.
	return fi.SargableCombo(ids, e, requestedTypes, eFTs)
}

func (fi *FlexIndex) SargableCombo(ids Identifiers, e expression.Expression,
	requestedTypes []string, eFTs FieldTypes) (FieldTracks, bool, *FlexBuild, error) {
	if _, ok := e.(*expression.And); ok { // Handle AND composite.
		return fi.SargableComposite(ids, collectConjunctExprs(e, nil), requestedTypes, eFTs, "conjunct")
	}

	if _, ok := e.(*expression.Or); ok { // Handle OR composite.
		return fi.SargableComposite(ids, collectDisjunctExprs(e, nil), requestedTypes, eFTs, "disjunct")
	}

	if _, ok := e.(*expression.In); ok { // Handle IN composite.
		// Only when resolved to an OR. The list is not known otherwise (ex: a field, subquery,
		// parameter without a value) or is empty: not-sargable.
		if or, ok := resolveExpr(e).(*expression.Or); ok {
			return fi.SargableComposite(ids, collectDisjunctExprs(or, nil), requestedTypes, eFTs, "disjunct")
		}
	}

	if a, ok := e.(*expression.Any); ok { // Handle ANY-SATISFIES.
		return fi.SargableAnySatisfies(ids, a, requestedTypes, eFTs, false)
	}

	if a, ok := e.(*expression.AnyEvery); ok { // ANY-AND-EVERY-SATISFIES.
		return fi.SargableAnySatisfies(ids, a, requestedTypes, eFTs, true)
	}

	// Otherwise, any other expr that references or uses any of our
	// indexedFields (in a non-supported way) is not-sargable.
	// Ex: ROUND(myIndexedField) > 100.
	// (can be filtered out though)
	if used, err := CheckFieldsUsed(fi.IndexedFields, ids, e); err != nil || used {
		return nil, true, nil, err
	}

	// Otherwise, any other expression is filterable as a "false
	// positive" case.  Ex: fieldWeDontCareAbout > 100.
	return nil, true, nil, nil
}

// ---------------------------------------------------------------

// Processes a composite expression (AND's/OR's) via recursion.
func (fi *FlexIndex) SargableComposite(ids Identifiers,
	es expression.Expressions, requestedTypes []string, eFTs FieldTypes, kind string) (
	rFieldTracks FieldTracks, rNeedsFiltering bool, rFB *FlexBuild, err error) {
	conjunct := kind == "conjunct"
	if conjunct {
		// A conjunct allows us to build up field-type knowledge from
		// the expressions, possibly with filtering out some of them.
		var ok bool
		es, eFTs, ok = LearnConjunctFieldTypes(fi.IndexedFields, ids, es, eFTs)
		if !ok {
			return nil, true, nil, nil // Type mismatch is not-sargable.
		}
	}

	// Loop through the expressions and recurse.  Return early if we
	// find an expression that's not-sargable or isn't filterable.
	for _, cExpr := range es {
		cFieldTracks, cNeedsFiltering, cFB, err := fi.Sargable(ids, cExpr, requestedTypes, eFTs)
		if err != nil {
			return nil, false, nil, err
		}

		// Add the recursion's result to our composite results.
		for cFieldTrack, n := range cFieldTracks {
			if rFieldTracks == nil {
				rFieldTracks = FieldTracks{}
			}
			rFieldTracks[cFieldTrack] += n
		}

		rNeedsFiltering = rNeedsFiltering || cNeedsFiltering

		if cFB != nil {
			if rFB == nil {
				rFB = &FlexBuild{Kind: kind}
			}
			rFB.Children = append(rFB.Children, cFB)
		}

		if len(cFieldTracks) > 0 {
			continue // Expression sargable.
		}

		if cNeedsFiltering && conjunct {
			continue // Expression is filterable when conjunct'ing.
		}

		return nil, true, nil, nil // Expression not-sargable, can be filtered out
	}

	// All expressions were sargable or ok for filtering.
	return rFieldTracks, rNeedsFiltering, rFB, nil
}

// ---------------------------------------------------------------

// Process ANY-(AND-EVERY)-SATISFIES by pushing onto identifiers stack.
func (fi *FlexIndex) SargableAnySatisfies(ids Identifiers,
	a expression.CollPredicate, requestedTypes []string, ftypes FieldTypes,
	forceNeedsFiltering bool) (FieldTracks, bool, *FlexBuild, error) {
	// For now, only 1 binding, as chain semantics is underspecified.
	ids, ok := ids.Push(a.Bindings(), 1)
	if !ok {
		return nil, false, nil, nil
	}

	e := a.Satisfies()
	if !forceNeedsFiltering {
		// In case of ANY-SATISFIES, if in case of multiple predicates -
		// force filtering as FTS does not track index position within an array.

		switch e.(type) {
		case *expression.And:
			forceNeedsFiltering = true
		case *expression.Or:
			forceNeedsFiltering = true
		case *expression.Any:
			forceNeedsFiltering = true
		case *expression.AnyEvery:
			forceNeedsFiltering = true
		default:
		}
	}

	ft, needsFiltering, fb, err := fi.Sargable(ids, e, requestedTypes, ftypes)

	return ft, needsFiltering || forceNeedsFiltering, fb, err
}

// ----------------------------------------------------------------

// FlexBuild represents hierarchical state that's gathered during
// Sargable() recursion, which can be used to formulate an index scan.
type FlexBuild struct {
	Kind        string
	Children    []*FlexBuild
	Data        interface{}   // Depends on the kind.
	KNNData     []interface{} // Optional KNN Data, available only for SEARCH(..) & ApproxVectorDistance(..) functions.
	KNNOperator string        // Optional, and applicable only when KNNData is available.
}

// ftsDecodeVectorFormat reports whether DECODE_VECTOR(field, isBigEndian,
// vectorType, elementType) decodes the format FTS uses for vector_base64:
// little-endian, dense, fp32. Omitted arguments take those defaults.
// Non-constant arguments cannot be checked at plan time, so they fail.
func ftsDecodeVectorFormat(ops expression.Expressions) bool {
	for i := 1; i < len(ops); i++ {
		v := ops[i].Value()
		if v == nil {
			return false
		}
		switch i {
		case 1: // isBigEndian
			if v.Type() != value.BOOLEAN || v.Truth() {
				return false
			}
		case 2: // vector type
			if v.Type() != value.STRING ||
				strings.ToLower(v.ToString()) != "dense" {
				return false
			}
		case 3: // element type
			if v.Type() != value.STRING ||
				strings.ToLower(v.ToString()) != "fp32" {
				return false
			}
		default:
			return false
		}
	}
	return true
}
