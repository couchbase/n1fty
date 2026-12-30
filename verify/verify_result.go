// Copyright 2019-Present Couchbase, Inc.
//
// Use of this software is governed by the Business Source License included in
// the file licenses/BSL-Couchbase.txt.  As of the Change Date specified in that
// file, in accordance with the Business Source License, use of this software
// will be governed by the Apache License, Version 2.0, included in the file
// licenses/APL2.txt.

package verify

import (
	"strings"
	"sync"

	"github.com/blevesearch/bleve/v2"
	"github.com/blevesearch/bleve/v2/mapping"
	"github.com/blevesearch/bleve/v2/registry"
	"github.com/blevesearch/sear"

	"github.com/couchbase/cbft"
	"github.com/couchbase/n1fty/util"
	"github.com/couchbase/query/datastore"
	"github.com/couchbase/query/errors"
	"github.com/couchbase/query/value"
)

func init() {
	registry.RegisterIndexType(sear.Name, sear.New)
}

// NewVerify expects nameAndKeyspace to be either of:
//   - `bucket_name`
//   - `bucket_name.scope_name.collection_name`
func NewVerify(nameAndKeyspace, field string, query, options value.Value,
	parallelism int) (
	datastore.Verify, errors.Error) {
	if query == nil {
		return nil, util.N1QLError(nil, "query/options not provided")
	}

	var skip bool
	if options != nil {
		skipVal, skipValAvailable := options.Field("skipVerify")
		if skipValAvailable {
			if skipVal.Type() == value.BOOLEAN {
				skip = skipVal.Actual().(bool)
			} else if skipVal.Type() == value.STRING {
				if skipVal.Actual().(string) == "true" {
					skip = true
				}
			}
		}
	}

	if parallelism < 1 {
		parallelism = 1
	}

	return &VerifyCtx{
		nameAndKeyspace: nameAndKeyspace,
		field:           field,
		query:           query,
		options:         options,
		skip:            skip,
		parallelism:     uint32(parallelism),
	}, nil
}

func (v *VerifyCtx) isCtxInitialised() bool {
	v.l.RLock()
	rv := v.initialised
	v.l.RUnlock()
	return rv
}

func (v *VerifyCtx) initVerifyCtx() errors.Error {
	v.l.Lock()
	if v.initialised {
		v.l.Unlock()
		return nil
	}
	defer v.l.Unlock()

	queryFields, searchRequest, _, _, _, err := util.ParseQueryToSearchRequest(
		v.field, v.query)
	if err != nil {
		return util.N1QLError(err, "")
	}

	var idxMapping mapping.IndexMapping
	var scope, collection string
	var typeMappings []string
	var docConfig *cbft.BleveDocumentConfig

	var indexOptionAvailable bool
	if v.options != nil {
		_, indexOptionAvailable = v.options.Field("index")
	}
	if !indexOptionAvailable {
		// in case index option isn't available, use the query fields to
		// build an index mapping that covers all the necessary fields.
		idxMapping = util.BuildIndexMappingOnFields(queryFields, "", "")
	} else {
		indexVal, _ := v.options.Field("index")
		if indexVal.Type() == value.STRING {
			keyspace := util.FetchKeySpace(v.nameAndKeyspace)

			// check if indexUUID string is also available from the options.
			var indexUUID string
			indexUUIDVal, indexUUIDAvailable := v.options.Field("indexUUID")
			if indexUUIDAvailable {
				if indexUUIDVal.Type() == value.STRING {
					indexUUID = indexUUIDVal.Actual().(string)
				}
			}

			idxMapping, docConfig, scope, collection, typeMappings, err = util.FetchIndexMapping(
				indexVal.Actual().(string), indexUUID, keyspace)
			if err != nil {
				return util.N1QLError(nil, "index mapping not found")
			}

			if docConfig != nil && strings.HasPrefix(docConfig.Mode, "scope.collection.") {
				idxMapping = OptimizeIndexMapping(idxMapping, scope, collection, queryFields)
			} else {
				idxMapping = OptimizeIndexMapping(idxMapping, "", "", queryFields)
			}
		} else if indexVal.Type() == value.OBJECT {
			idxMapping, _ = util.ConvertValObjectToIndexMapping(indexVal)
			if idxMapping == nil {
				return util.N1QLError(nil, "index object not a valid mapping")
			}
			idxMapping = OptimizeIndexMapping(idxMapping, "", "", queryFields)
		} else {
			return util.N1QLError(nil, "unrecognizable index option")
		}
	}

	v.idxs = initIdxsQueue(v.parallelism)

	// Create as many in-memory bleve indexes (sear) for evaluating the hits
	// to support concurrency during evaluation
	for x := uint32(0); x < v.parallelism; x++ {
		idx, err := bleve.NewUsing("", idxMapping, sear.Name, sear.Name, nil)
		if err != nil {
			return util.N1QLError(err, "")
		}

		v.idxs.enqueue(idx)
	}

	defaultType := "_default"
	if imi, ok := idxMapping.(*mapping.IndexMappingImpl); ok {
		defaultType = imi.DefaultType
	}

	v.m = idxMapping
	if v.sr, err = searchRequest.ConvertToBleveSearchRequest(); err != nil {
		return util.N1QLError(err, "could not generate *bleve.SearchRequest")
	}
	v.sr.Size = 1
	v.sr.From = 0
	v.defaultType = defaultType
	v.docConfig = docConfig
	v.scope = scope
	v.collection = collection
	v.typeMappings = typeMappings
	v.initialised = true

	return nil
}

type VerifyCtx struct {
	nameAndKeyspace string
	field           string
	query           value.Value
	options         value.Value
	skip            bool

	l           sync.RWMutex
	initialised bool

	m            mapping.IndexMapping
	scope        string
	collection   string
	typeMappings []string
	sr           *bleve.SearchRequest
	defaultType  string
	docConfig    *cbft.BleveDocumentConfig

	idxs        *idxsQueue
	parallelism uint32
}

func (v *VerifyCtx) Evaluate(item value.Value) (bool, errors.Error) {
	if v.skip {
		// skip evaluation
		return true, nil
	}

	if !v.isCtxInitialised() {
		err := v.initVerifyCtx()
		if err != nil {
			return false, err
		}
	}

	key := "k"
	if annotatedItem, ok := item.(value.AnnotatedValue); ok {
		if keyStr, ok := annotatedItem.GetId().(string); ok {
			key = keyStr
		}
		xattrs := annotatedItem.GetMetaField(value.META_XATTRS)
		if xattrs != nil {
			item.SetField("_$xattrs", xattrs)
		}
	}

	doc, _ := plainValue(item.Actual())
	if v.docConfig != nil {
		bdoc := v.docConfig.BuildDocumentFromObj([]byte(key), doc, v.defaultType)
		if strings.HasPrefix(v.docConfig.Mode, "scope.collection.") &&
			len(v.scope) > 0 && len(v.collection) > 0 {
			// decorate type with scope and collection info
			typ := v.scope + "." + v.collection
			for _, t := range v.typeMappings {
				if bdoc.Type() == t {
					// append type information only if the type mapping specifies a
					// 'type' and the document's matches it.
					typ += "." + t
					break
				}
			}

			bdoc.SetType(typ)
		}
		doc = bdoc
	}

	idx := v.idxs.dequeue()
	defer v.idxs.enqueue(idx)

	err := idx.Index(key, doc)
	if err != nil {
		return false, util.N1QLError(err, "Index error")
	}

	res, err := idx.Search(v.sr)
	if err != nil {
		return false, util.N1QLError(err, "search failed")
	}

	if len(res.Hits) < 1 {
		return false, nil
	}

	return true, nil
}

// plainValue returns val without any value.Value in it: a document changed by
// a query or a transaction can have them, at any level, and bleve finds nothing
// in them. The document isn't modified, a part of it is copied only if needed.
func plainValue(val interface{}) (rv interface{}, copied bool) {
	switch val := val.(type) {
	case value.Value:
		rv, _ = plainValue(val.Actual())
		return rv, true
	case map[string]interface{}:
		var m map[string]interface{}
		for k, e := range val {
			if pe, ok := plainValue(e); ok {
				if m == nil {
					m = make(map[string]interface{}, len(val))
					for k1, e1 := range val {
						m[k1] = e1
					}
				}
				m[k] = pe
			}
		}
		if m != nil {
			return m, true
		}
	case []interface{}:
		var a []interface{}
		for i, e := range val {
			if pe, ok := plainValue(e); ok {
				if a == nil {
					a = make([]interface{}, len(val))
					copy(a, val)
				}
				a[i] = pe
			}
		}
		if a != nil {
			return a, true
		}
	case value.Values:
		a := make([]interface{}, len(val))
		for i, e := range val {
			a[i], _ = plainValue(e)
		}
		return a, true
	}

	return val, false
}

// -----------------------------------------------------------------------------

// buffered channel of indexes to support parallelism
type idxsQueue struct {
	ch chan bleve.Index
}

func initIdxsQueue(capacity uint32) *idxsQueue {
	return &idxsQueue{
		ch: make(chan bleve.Index, capacity),
	}
}

func (i *idxsQueue) enqueue(idx bleve.Index) {
	i.ch <- idx
}

func (i *idxsQueue) dequeue() bleve.Index {
	return <-i.ch
}
