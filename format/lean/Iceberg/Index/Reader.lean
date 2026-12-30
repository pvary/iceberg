/-
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-/

import Iceberg.Index

/-!
# Index Specification: Reading an Index

How a reader finds index entries in an extract. A reader always scans: it selects region files by their tracking file
entries, and returns the index entries for which a filter is true (`scan`). It selects region files by:

* A complete ordering key, for a lookup: `regionFor?`. In the region file, it can read only the matching index entries,
  because they are next to each other: `readRun`.
* Several complete ordering keys, for a batch lookup: `regionsForKeys`.
* A range of ordering keys or key prefixes: `regionsInRange`. A range of a column can be such a range as well,
  and so can the part of an index that one writer or reader handles: `ExtractData.scanShard`.
* The bounds in `content_stats`, for a range of values of any field: `Region.mayContain`.
-/

open Iceberg.ExpressionLanguage (Context)

namespace Iceberg.Index

/-- A scan: the index entries of the given region files for which a filter is true. -/
def scan (regions : List Region) (filter : IndexEntry → Bool) : List IndexEntry :=
  (regions.flatMap (·.entries)).filter filter

/-- Whether a scan returns exactly the index entries of the live rows for which the filter is true, including
duplicates. -/
def ScanIsExact {Expr : Type} (table : Table) (metadata : IndexMetadata Expr) (schema : Schema) (snapshot : Snapshot)
    (regions : List Region) (filter : IndexEntry → Bool) : Prop :=
  ∃ live, indexEntries? table metadata schema snapshot = some live ∧
    (scan regions filter).Perm (live.filter filter)

variable {Expr : Type} [ExpressionLanguage Expr]

/-! ## Lookups -/

/-- The only region file that can contain an ordering key: the first one whose maximum ordering key is not less. -/
def regionFor? (regions : List Region) (key : OrderingKey) : Option Region :=
  regions.find? fun region => keyLE key region.tracked.maxOrderingKey

/-- Whether an index entry has an ordering key. -/
def hasKey (context : Context Expr) (metadata : IndexMetadata Expr) (schema : Schema) (key : OrderingKey)
    (entry : IndexEntry) : Bool :=
  (orderingKey? context metadata schema entry).any fun k => compareKeys k key == some .eq

/-- The index entries that a lookup returns. -/
def ExtractData.lookup (context : Context Expr) (metadata : IndexMetadata Expr) (data : ExtractData)
    (key : OrderingKey) : List IndexEntry :=
  scan (regionFor? data.regions key).toList (hasKey context metadata data.schema key)

/-- Whether an index entry has a smaller ordering key. -/
def hasSmallerKey (context : Context Expr) (metadata : IndexMetadata Expr) (schema : Schema) (key : OrderingKey)
    (entry : IndexEntry) : Bool :=
  (orderingKey? context metadata schema entry).any fun k => keyLT k key

/-- The index entries that a lookup reads from a sorted region file: it seeks to the first entry that is not smaller,
and stops at the first entry that does not have the key. -/
def readRun (context : Context Expr) (metadata : IndexMetadata Expr) (schema : Schema) (key : OrderingKey)
    (region : Region) : List IndexEntry :=
  (region.entries.dropWhile (hasSmallerKey context metadata schema key)).takeWhile (hasKey context metadata schema key)

/-- The region files that a batch lookup reads, in tracking file order: those that can contain one of the keys.
`previous` is the maximum ordering key of the preceding region file, which all following keys are greater than. -/
def regionsForKeys (keys : List OrderingKey) (previous : Option OrderingKey) : List Region → List Region
  | [] => []
  | region :: regions =>
    let max := region.tracked.maxOrderingKey
    if keys.any fun key => keyLE key max && previous.all (keyLT · key) then
      region :: regionsForKeys keys (some max) regions
    else
      regionsForKeys keys (some max) regions

/-- The index entries that a lookup of several keys returns. It reads the tracking file and every region file once. -/
def ExtractData.batchLookup (context : Context Expr) (metadata : IndexMetadata Expr) (data : ExtractData)
    (keys : List OrderingKey) : List IndexEntry :=
  scan (regionsForKeys keys none data.regions) fun entry =>
    keys.any fun key => hasKey context metadata data.schema key entry

/-! ## Ranges of ordering keys -/

/-- A range of ordering keys. Bounds are inclusive and can be prefixes of a key. A missing bound is not checked. -/
structure KeyRange where
  lower : Option (List Value)
  upper : Option (List Value)

structure KeyRange.Contains (range : KeyRange) (key : OrderingKey) : Prop where
  lower : ∀ bound ∈ range.lower, keyLE bound (key.take bound.length)
  upper : ∀ bound ∈ range.upper, keyLE (key.take bound.length) bound

/-- The region files that a range scan reads, in tracking file order. `previous` is the maximum ordering key of the
preceding region file, which all following keys are greater than. The scan stops at the first region file that is above
the range. -/
def regionsInRange (range : KeyRange) (previous : Option OrderingKey) : List Region → List Region
  | [] => []
  | region :: regions =>
    let max := region.tracked.maxOrderingKey
    let below := range.lower.any fun bound => keyLT (max.take bound.length) bound
    let above := previous.any fun key => range.upper.any fun bound => keyLT bound (key.take bound.length)
    if above then
      []
    else if below then
      regionsInRange range (some max) regions
    else
      region :: regionsInRange range (some max) regions

/-- The index entries of one shard: `shardOf` assigns every ordering key to a shard, and `range` contains the keys of
the shard. -/
def ExtractData.scanShard {Shard : Type} [DecidableEq Shard] (context : Context Expr) (metadata : IndexMetadata Expr)
    (data : ExtractData) (shardOf : OrderingKey → Shard) (range : Shard → KeyRange) (shard : Shard) : List IndexEntry :=
  scan (regionsInRange (range shard) none data.regions) fun entry =>
    (orderingKey? context metadata data.schema entry).any fun key => shardOf key = shard

/-! ### Range filters on a column

A range filter on a column becomes a range of key prefixes if the first field of the ordering key is an order preserving
expression of the column. -/

def valueLE (a b : Value) : Bool := a.order? b == some .lt || a.order? b == some .eq

/-- Whether an expression is order preserving: a greater value of the column never produces a smaller result. -/
def OrderPreserving (context : Context Expr) (schema : Schema) (expr : Expr) (column : FieldId) : Prop :=
  ∀ values values' a b result result', values column = some a → values' column = some b →
    ExpressionLanguage.evaluate context schema expr values = some result →
      ExpressionLanguage.evaluate context schema expr values' = some result' → valueLE a b → valueLE result result'

/-- The result of an expression for a value of a column, such as a bound of a filter. -/
def evaluateFor (context : Context Expr) (schema : Schema) (expr : Expr) (column : FieldId) (v : Value) :
    Option Value :=
  ExpressionLanguage.evaluate context schema expr fun id => if id = column then some v else none

/-! ## Ranges of values in `content_stats` -/

/-- A range of values of a field. Bounds are inclusive and are compared as in filters. A missing bound is not
checked. -/
structure ValueRange where
  lower : Option Value
  upper : Option Value

structure ValueRange.Contains (range : ValueRange) (v : Value) : Prop where
  lower : ∀ bound ∈ range.lower, v.compare? bound = some .gt ∨ v.compare? bound = some .eq
  upper : ∀ bound ∈ range.upper, v.compare? bound = some .lt ∨ v.compare? bound = some .eq

/-- Whether a file can have a value in a range, given the statistics of the field.

Bounds are compared as in filters, so that an upper bound of `-0.0` does not exclude the filter `x >= 0.0`. -/
def statsMayContain (stats : FieldStats) (range : ValueRange) : Bool :=
  !(stats.upperBound.any fun max => range.lower.any fun bound => max.compare? bound == some .lt) &&
    !(stats.lowerBound.any fun min => range.upper.any fun bound => min.compare? bound == some .gt)

/-- Whether a scan has to read a region file, given a range of a field. `type` is the current type of its bounds, which
is also the type of the range. A region file without statistics of the field is always read. -/
def Region.mayContain (id : FieldId) (type : IcebergType) (range : ValueRange) (region : Region) : Bool :=
  (region.tracked.contentStats.bind fun stats => stats.find? (·.fieldId == id)).all fun stats =>
    statsMayContain (stats.readAs type) range

end Iceberg.Index
