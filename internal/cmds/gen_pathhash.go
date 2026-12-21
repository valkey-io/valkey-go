// Code generated DO NOT EDIT

package cmds

import "strconv"

type Phdel Incomplete

func (b Builder) Phdel() (c Phdel) {
	c = Phdel{cs: get(), ks: b.ks}
	c.cs.s = append(c.cs.s, "PHDEL")
	return c
}

func (c Phdel) Key(key string) PhdelKey {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, key)
	return (PhdelKey)(c)
}

type PhdelField Incomplete

func (c PhdelField) Field(field ...string) PhdelField {
	c.cs.s = append(c.cs.s, field...)
	return c
}

func (c PhdelField) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type PhdelKey Incomplete

func (c PhdelKey) Path(path string) PhdelPath {
	c.cs.s = append(c.cs.s, path)
	return (PhdelPath)(c)
}

type PhdelPath Incomplete

func (c PhdelPath) Field(field ...string) PhdelField {
	c.cs.s = append(c.cs.s, field...)
	return (PhdelField)(c)
}

func (c PhdelPath) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type Phget Incomplete

func (b Builder) Phget() (c Phget) {
	c = Phget{cs: get(), ks: b.ks, cf: int16(readonly)}
	c.cs.s = append(c.cs.s, "PHGET")
	return c
}

func (c Phget) Key(key string) PhgetKey {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, key)
	return (PhgetKey)(c)
}

type PhgetField Incomplete

func (c PhgetField) Field(field ...string) PhgetField {
	c.cs.s = append(c.cs.s, field...)
	return c
}

func (c PhgetField) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

func (c PhgetField) Cache() Cacheable {
	c.cs.Build()
	return Cacheable{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type PhgetKey Incomplete

func (c PhgetKey) Path(path string) PhgetPath {
	c.cs.s = append(c.cs.s, path)
	return (PhgetPath)(c)
}

type PhgetPath Incomplete

func (c PhgetPath) Field(field ...string) PhgetField {
	c.cs.s = append(c.cs.s, field...)
	return (PhgetField)(c)
}

type Phgetall Incomplete

func (b Builder) Phgetall() (c Phgetall) {
	c = Phgetall{cs: get(), ks: b.ks, cf: int16(readonly)}
	c.cs.s = append(c.cs.s, "PHGETALL")
	return c
}

func (c Phgetall) Key(key string) PhgetallKey {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, key)
	return (PhgetallKey)(c)
}

type PhgetallKey Incomplete

func (c PhgetallKey) Path(path string) PhgetallPath {
	c.cs.s = append(c.cs.s, path)
	return (PhgetallPath)(c)
}

type PhgetallPath Incomplete

func (c PhgetallPath) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

func (c PhgetallPath) Cache() Cacheable {
	c.cs.Build()
	return Cacheable{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type Phmget Incomplete

func (b Builder) Phmget() (c Phmget) {
	c = Phmget{cs: get(), ks: b.ks, cf: int16(readonly)}
	c.cs.s = append(c.cs.s, "PHMGET")
	return c
}

func (c Phmget) Key(key string) PhmgetKey {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, key)
	return (PhmgetKey)(c)
}

type PhmgetDataField Incomplete

func (c PhmgetDataField) Field(field ...string) PhmgetDataField {
	c.cs.s = append(c.cs.s, field...)
	return c
}

func (c PhmgetDataField) Path(path string) PhmgetDataPath {
	c.cs.s = append(c.cs.s, path)
	return (PhmgetDataPath)(c)
}

func (c PhmgetDataField) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

func (c PhmgetDataField) Cache() Cacheable {
	c.cs.Build()
	return Cacheable{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type PhmgetDataFields Incomplete

func (c PhmgetDataFields) Numfields(numfields int64) PhmgetDataNumfields {
	c.cs.s = append(c.cs.s, strconv.FormatInt(numfields, 10))
	return (PhmgetDataNumfields)(c)
}

type PhmgetDataNumfields Incomplete

func (c PhmgetDataNumfields) Field(field ...string) PhmgetDataField {
	c.cs.s = append(c.cs.s, field...)
	return (PhmgetDataField)(c)
}

type PhmgetDataPath Incomplete

func (c PhmgetDataPath) Fields() PhmgetDataFields {
	c.cs.s = append(c.cs.s, "FIELDS")
	return (PhmgetDataFields)(c)
}

type PhmgetKey Incomplete

func (c PhmgetKey) Path(path string) PhmgetDataPath {
	c.cs.s = append(c.cs.s, path)
	return (PhmgetDataPath)(c)
}

type Phmset Incomplete

func (b Builder) Phmset() (c Phmset) {
	c = Phmset{cs: get(), ks: b.ks}
	c.cs.s = append(c.cs.s, "PHMSET")
	return c
}

func (c Phmset) Key(key string) PhmsetKey {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, key)
	return (PhmsetKey)(c)
}

type PhmsetDataFieldValue Incomplete

func (c PhmsetDataFieldValue) FieldValue(field string, value string) PhmsetDataFieldValue {
	c.cs.s = append(c.cs.s, field, value)
	return c
}

func (c PhmsetDataFieldValue) Path(path string) PhmsetDataPath {
	c.cs.s = append(c.cs.s, path)
	return (PhmsetDataPath)(c)
}

func (c PhmsetDataFieldValue) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type PhmsetDataFields Incomplete

func (c PhmsetDataFields) Numfields(numfields int64) PhmsetDataNumfields {
	c.cs.s = append(c.cs.s, strconv.FormatInt(numfields, 10))
	return (PhmsetDataNumfields)(c)
}

type PhmsetDataNumfields Incomplete

func (c PhmsetDataNumfields) FieldValue() PhmsetDataFieldValue {
	return (PhmsetDataFieldValue)(c)
}

type PhmsetDataPath Incomplete

func (c PhmsetDataPath) Fields() PhmsetDataFields {
	c.cs.s = append(c.cs.s, "FIELDS")
	return (PhmsetDataFields)(c)
}

type PhmsetKey Incomplete

func (c PhmsetKey) Path(path string) PhmsetDataPath {
	c.cs.s = append(c.cs.s, path)
	return (PhmsetDataPath)(c)
}

type Phpathcount Incomplete

func (b Builder) Phpathcount() (c Phpathcount) {
	c = Phpathcount{cs: get(), ks: b.ks, cf: int16(readonly)}
	c.cs.s = append(c.cs.s, "PHPATHCOUNT")
	return c
}

func (c Phpathcount) Key(key string) PhpathcountKey {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, key)
	return (PhpathcountKey)(c)
}

type PhpathcountKey Incomplete

func (c PhpathcountKey) Prefix(prefix string) PhpathcountPrefix {
	c.cs.s = append(c.cs.s, "PREFIX", prefix)
	return (PhpathcountPrefix)(c)
}

func (c PhpathcountKey) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

func (c PhpathcountKey) Cache() Cacheable {
	c.cs.Build()
	return Cacheable{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type PhpathcountPrefix Incomplete

func (c PhpathcountPrefix) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

func (c PhpathcountPrefix) Cache() Cacheable {
	c.cs.Build()
	return Cacheable{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type Phpathdel Incomplete

func (b Builder) Phpathdel() (c Phpathdel) {
	c = Phpathdel{cs: get(), ks: b.ks}
	c.cs.s = append(c.cs.s, "PHPATHDEL")
	return c
}

func (c Phpathdel) Key(key string) PhpathdelKey {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, key)
	return (PhpathdelKey)(c)
}

type PhpathdelKey Incomplete

func (c PhpathdelKey) Path(path string) PhpathdelPath {
	c.cs.s = append(c.cs.s, path)
	return (PhpathdelPath)(c)
}

type PhpathdelPath Incomplete

func (c PhpathdelPath) Withsubpaths() PhpathdelWithsubpaths {
	c.cs.s = append(c.cs.s, "WITHSUBPATHS")
	return (PhpathdelWithsubpaths)(c)
}

func (c PhpathdelPath) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type PhpathdelWithsubpaths Incomplete

func (c PhpathdelWithsubpaths) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type Phpathexists Incomplete

func (b Builder) Phpathexists() (c Phpathexists) {
	c = Phpathexists{cs: get(), ks: b.ks, cf: int16(readonly)}
	c.cs.s = append(c.cs.s, "PHPATHEXISTS")
	return c
}

func (c Phpathexists) Key(key string) PhpathexistsKey {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, key)
	return (PhpathexistsKey)(c)
}

type PhpathexistsKey Incomplete

func (c PhpathexistsKey) Path(path string) PhpathexistsPath {
	c.cs.s = append(c.cs.s, path)
	return (PhpathexistsPath)(c)
}

type PhpathexistsPath Incomplete

func (c PhpathexistsPath) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

func (c PhpathexistsPath) Cache() Cacheable {
	c.cs.Build()
	return Cacheable{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type Phpathscan Incomplete

func (b Builder) Phpathscan() (c Phpathscan) {
	c = Phpathscan{cs: get(), ks: b.ks, cf: int16(readonly)}
	c.cs.s = append(c.cs.s, "PHPATHSCAN")
	return c
}

func (c Phpathscan) Key(key string) PhpathscanKey {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, key)
	return (PhpathscanKey)(c)
}

type PhpathscanCount Incomplete

func (c PhpathscanCount) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type PhpathscanCursor Incomplete

func (c PhpathscanCursor) Prefix(prefix string) PhpathscanPrefix {
	c.cs.s = append(c.cs.s, "PREFIX", prefix)
	return (PhpathscanPrefix)(c)
}

func (c PhpathscanCursor) Count(count int64) PhpathscanCount {
	c.cs.s = append(c.cs.s, "COUNT", strconv.FormatInt(count, 10))
	return (PhpathscanCount)(c)
}

func (c PhpathscanCursor) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type PhpathscanKey Incomplete

func (c PhpathscanKey) Cursor(cursor string) PhpathscanCursor {
	c.cs.s = append(c.cs.s, cursor)
	return (PhpathscanCursor)(c)
}

type PhpathscanPrefix Incomplete

func (c PhpathscanPrefix) Count(count int64) PhpathscanCount {
	c.cs.s = append(c.cs.s, "COUNT", strconv.FormatInt(count, 10))
	return (PhpathscanCount)(c)
}

func (c PhpathscanPrefix) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type Phprefixes Incomplete

func (b Builder) Phprefixes() (c Phprefixes) {
	c = Phprefixes{cs: get(), ks: b.ks, cf: int16(readonly)}
	c.cs.s = append(c.cs.s, "PHPREFIXES")
	return c
}

func (c Phprefixes) Key(key string) PhprefixesKey {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, key)
	return (PhprefixesKey)(c)
}

type PhprefixesCount Incomplete

func (c PhprefixesCount) Maxpathlen(maxPathBytes int64) PhprefixesMaxpathlen {
	c.cs.s = append(c.cs.s, "MAXPATHLEN", strconv.FormatInt(maxPathBytes, 10))
	return (PhprefixesMaxpathlen)(c)
}

func (c PhprefixesCount) Excludeself() PhprefixesExcludeself {
	c.cs.s = append(c.cs.s, "EXCLUDESELF")
	return (PhprefixesExcludeself)(c)
}

func (c PhprefixesCount) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

func (c PhprefixesCount) Cache() Cacheable {
	c.cs.Build()
	return Cacheable{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type PhprefixesExcludeself Incomplete

func (c PhprefixesExcludeself) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

func (c PhprefixesExcludeself) Cache() Cacheable {
	c.cs.Build()
	return Cacheable{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type PhprefixesKey Incomplete

func (c PhprefixesKey) Query(query string) PhprefixesQuery {
	c.cs.s = append(c.cs.s, query)
	return (PhprefixesQuery)(c)
}

type PhprefixesLengths Incomplete

func (c PhprefixesLengths) Withvalues() PhprefixesValuesWithvalues {
	c.cs.s = append(c.cs.s, "WITHVALUES")
	return (PhprefixesValuesWithvalues)(c)
}

func (c PhprefixesLengths) Fields() PhprefixesValuesFieldsFields {
	c.cs.s = append(c.cs.s, "FIELDS")
	return (PhprefixesValuesFieldsFields)(c)
}

func (c PhprefixesLengths) Count(count int64) PhprefixesCount {
	c.cs.s = append(c.cs.s, "COUNT", strconv.FormatInt(count, 10))
	return (PhprefixesCount)(c)
}

func (c PhprefixesLengths) Maxpathlen(maxPathBytes int64) PhprefixesMaxpathlen {
	c.cs.s = append(c.cs.s, "MAXPATHLEN", strconv.FormatInt(maxPathBytes, 10))
	return (PhprefixesMaxpathlen)(c)
}

func (c PhprefixesLengths) Excludeself() PhprefixesExcludeself {
	c.cs.s = append(c.cs.s, "EXCLUDESELF")
	return (PhprefixesExcludeself)(c)
}

func (c PhprefixesLengths) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

func (c PhprefixesLengths) Cache() Cacheable {
	c.cs.Build()
	return Cacheable{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type PhprefixesMaxpathlen Incomplete

func (c PhprefixesMaxpathlen) Excludeself() PhprefixesExcludeself {
	c.cs.s = append(c.cs.s, "EXCLUDESELF")
	return (PhprefixesExcludeself)(c)
}

func (c PhprefixesMaxpathlen) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

func (c PhprefixesMaxpathlen) Cache() Cacheable {
	c.cs.Build()
	return Cacheable{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type PhprefixesQuery Incomplete

func (c PhprefixesQuery) Lengths() PhprefixesLengths {
	c.cs.s = append(c.cs.s, "LENGTHS")
	return (PhprefixesLengths)(c)
}

func (c PhprefixesQuery) Withvalues() PhprefixesValuesWithvalues {
	c.cs.s = append(c.cs.s, "WITHVALUES")
	return (PhprefixesValuesWithvalues)(c)
}

func (c PhprefixesQuery) Fields() PhprefixesValuesFieldsFields {
	c.cs.s = append(c.cs.s, "FIELDS")
	return (PhprefixesValuesFieldsFields)(c)
}

func (c PhprefixesQuery) Count(count int64) PhprefixesCount {
	c.cs.s = append(c.cs.s, "COUNT", strconv.FormatInt(count, 10))
	return (PhprefixesCount)(c)
}

func (c PhprefixesQuery) Maxpathlen(maxPathBytes int64) PhprefixesMaxpathlen {
	c.cs.s = append(c.cs.s, "MAXPATHLEN", strconv.FormatInt(maxPathBytes, 10))
	return (PhprefixesMaxpathlen)(c)
}

func (c PhprefixesQuery) Excludeself() PhprefixesExcludeself {
	c.cs.s = append(c.cs.s, "EXCLUDESELF")
	return (PhprefixesExcludeself)(c)
}

func (c PhprefixesQuery) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

func (c PhprefixesQuery) Cache() Cacheable {
	c.cs.Build()
	return Cacheable{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type PhprefixesValuesFieldsField Incomplete

func (c PhprefixesValuesFieldsField) Field(field ...string) PhprefixesValuesFieldsField {
	c.cs.s = append(c.cs.s, field...)
	return c
}

func (c PhprefixesValuesFieldsField) Count(count int64) PhprefixesCount {
	c.cs.s = append(c.cs.s, "COUNT", strconv.FormatInt(count, 10))
	return (PhprefixesCount)(c)
}

func (c PhprefixesValuesFieldsField) Maxpathlen(maxPathBytes int64) PhprefixesMaxpathlen {
	c.cs.s = append(c.cs.s, "MAXPATHLEN", strconv.FormatInt(maxPathBytes, 10))
	return (PhprefixesMaxpathlen)(c)
}

func (c PhprefixesValuesFieldsField) Excludeself() PhprefixesExcludeself {
	c.cs.s = append(c.cs.s, "EXCLUDESELF")
	return (PhprefixesExcludeself)(c)
}

func (c PhprefixesValuesFieldsField) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

func (c PhprefixesValuesFieldsField) Cache() Cacheable {
	c.cs.Build()
	return Cacheable{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type PhprefixesValuesFieldsFields Incomplete

func (c PhprefixesValuesFieldsFields) Numfields(numfields int64) PhprefixesValuesFieldsNumfields {
	c.cs.s = append(c.cs.s, strconv.FormatInt(numfields, 10))
	return (PhprefixesValuesFieldsNumfields)(c)
}

type PhprefixesValuesFieldsNumfields Incomplete

func (c PhprefixesValuesFieldsNumfields) Field(field ...string) PhprefixesValuesFieldsField {
	c.cs.s = append(c.cs.s, field...)
	return (PhprefixesValuesFieldsField)(c)
}

type PhprefixesValuesWithvalues Incomplete

func (c PhprefixesValuesWithvalues) Count(count int64) PhprefixesCount {
	c.cs.s = append(c.cs.s, "COUNT", strconv.FormatInt(count, 10))
	return (PhprefixesCount)(c)
}

func (c PhprefixesValuesWithvalues) Maxpathlen(maxPathBytes int64) PhprefixesMaxpathlen {
	c.cs.s = append(c.cs.s, "MAXPATHLEN", strconv.FormatInt(maxPathBytes, 10))
	return (PhprefixesMaxpathlen)(c)
}

func (c PhprefixesValuesWithvalues) Excludeself() PhprefixesExcludeself {
	c.cs.s = append(c.cs.s, "EXCLUDESELF")
	return (PhprefixesExcludeself)(c)
}

func (c PhprefixesValuesWithvalues) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

func (c PhprefixesValuesWithvalues) Cache() Cacheable {
	c.cs.Build()
	return Cacheable{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type Phscan Incomplete

func (b Builder) Phscan() (c Phscan) {
	c = Phscan{cs: get(), ks: b.ks, cf: int16(readonly)}
	c.cs.s = append(c.cs.s, "PHSCAN")
	return c
}

func (c Phscan) Key(key string) PhscanKey {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, key)
	return (PhscanKey)(c)
}

type PhscanCount Incomplete

func (c PhscanCount) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type PhscanCursor Incomplete

func (c PhscanCursor) Match(pattern string) PhscanMatch {
	c.cs.s = append(c.cs.s, "MATCH", pattern)
	return (PhscanMatch)(c)
}

func (c PhscanCursor) Count(count int64) PhscanCount {
	c.cs.s = append(c.cs.s, "COUNT", strconv.FormatInt(count, 10))
	return (PhscanCount)(c)
}

func (c PhscanCursor) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type PhscanKey Incomplete

func (c PhscanKey) Path(path string) PhscanPath {
	c.cs.s = append(c.cs.s, path)
	return (PhscanPath)(c)
}

type PhscanMatch Incomplete

func (c PhscanMatch) Count(count int64) PhscanCount {
	c.cs.s = append(c.cs.s, "COUNT", strconv.FormatInt(count, 10))
	return (PhscanCount)(c)
}

func (c PhscanMatch) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type PhscanPath Incomplete

func (c PhscanPath) Cursor(cursor uint64) PhscanCursor {
	c.cs.s = append(c.cs.s, strconv.FormatUint(cursor, 10))
	return (PhscanCursor)(c)
}

type Phset Incomplete

func (b Builder) Phset() (c Phset) {
	c = Phset{cs: get(), ks: b.ks}
	c.cs.s = append(c.cs.s, "PHSET")
	return c
}

func (c Phset) Key(key string) PhsetKey {
	if c.ks&NoSlot == NoSlot {
		c.ks = NoSlot | slot(key)
	} else {
		c.ks = check(c.ks, slot(key))
	}
	c.cs.s = append(c.cs.s, key)
	return (PhsetKey)(c)
}

type PhsetConditionFnx Incomplete

func (c PhsetConditionFnx) Fields() PhsetFields {
	c.cs.s = append(c.cs.s, "FIELDS")
	return (PhsetFields)(c)
}

type PhsetConditionFxx Incomplete

func (c PhsetConditionFxx) Fields() PhsetFields {
	c.cs.s = append(c.cs.s, "FIELDS")
	return (PhsetFields)(c)
}

type PhsetFieldValue Incomplete

func (c PhsetFieldValue) FieldValue(field string, value string) PhsetFieldValue {
	c.cs.s = append(c.cs.s, field, value)
	return c
}

func (c PhsetFieldValue) Build() Completed {
	c.cs.Build()
	return Completed{cs: c.cs, cf: uint16(c.cf), ks: c.ks}
}

type PhsetFields Incomplete

func (c PhsetFields) Numfields(numfields int64) PhsetNumfields {
	c.cs.s = append(c.cs.s, strconv.FormatInt(numfields, 10))
	return (PhsetNumfields)(c)
}

type PhsetKey Incomplete

func (c PhsetKey) Path(path string) PhsetPath {
	c.cs.s = append(c.cs.s, path)
	return (PhsetPath)(c)
}

type PhsetNumfields Incomplete

func (c PhsetNumfields) FieldValue() PhsetFieldValue {
	return (PhsetFieldValue)(c)
}

type PhsetPath Incomplete

func (c PhsetPath) Fnx() PhsetConditionFnx {
	c.cs.s = append(c.cs.s, "FNX")
	return (PhsetConditionFnx)(c)
}

func (c PhsetPath) Fxx() PhsetConditionFxx {
	c.cs.s = append(c.cs.s, "FXX")
	return (PhsetConditionFxx)(c)
}

func (c PhsetPath) Fields() PhsetFields {
	c.cs.s = append(c.cs.s, "FIELDS")
	return (PhsetFields)(c)
}
