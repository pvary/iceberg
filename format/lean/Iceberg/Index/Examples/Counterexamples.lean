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

import Iceberg.Index.Examples.KeyLookup
import Iceberg.Index.Proofs.Pruning

/-!
# Counterexamples

What goes wrong if a rule of the specification is not followed:

* A lookup misses rows if `max_ordering_key` is rounded: `rounded_up_misses_row`, `rounded_down_misses_row`.
* A scan misses rows if bounds are compared in sort order instead of as in filters: `sort_order_skips_negative_zero`.
* A scan misses rows if bounds are compared with values of another type: `unconverted_bound_skips_row`. Bounds that were
  stored as an earlier type are converted: `older_bound_is_converted`.
* A lookup misses rows if the expression of a stats-only field is not pure: `other_version_misses_row`.

The file also has the one exception for older region files, which does not break a rule: a date cannot be read after it
is promoted, if it is out of the range of the timestamp type: `out_of_range_date_not_readable`.
-/

namespace Iceberg.Index

/-! ## Rounding `max_ordering_key`

The region files of the example in Appendix C, but the `max_ordering_key` of the first one is rounded. -/

open KeyLookup in
def roundedData (max : OrderingKey) : ExtractData :=
  { data1 with regions := [{ region1 with tracked := { tracked1 with maxOrderingKey := max } }, region2] }

open KeyLookup in
/-- If the maximum is rounded up, a lookup of a key in the second region file reads the first one. -/
theorem rounded_up_misses_row : entry 20311 dataFile1 20 ∈ region2.entries ∧
    orderingKey? () metadata1 extractSchema (entry 20311 dataFile1 20) = some (key 243 20311) ∧
      (roundedData (key 243 100000)).lookup () metadata1 (key 243 20311) = [] := ⟨.head _, rfl, rfl⟩

open KeyLookup in
/-- If the maximum is rounded down, a lookup of the last key in the first region file reads the second one. -/
theorem rounded_down_misses_row : entry 84721 dataFile0 14 ∈ region1.entries ∧
    orderingKey? () metadata1 extractSchema (entry 84721 dataFile0 14) = some (key 242 84721) ∧
      (roundedData (key 242 80000)).lookup () metadata1 (key 242 84721) = [] := ⟨.tail _ (.tail _ (.head _)), rfl, rfl⟩

/-! ## Comparing bounds in sort order -/

/-- Bounds must be compared as in filters. The value `-0.0` is in the range `x >= 0.0`, but its file would be skipped if
the upper bound `-0.0` was compared in sort order. -/
theorem sort_order_skips_negative_zero :
    ValueRange.Contains { lower := some (.floating (.finite 0)), upper := none } (.floating .negativeZero) ∧
      (Value.floating .negativeZero).sortOrder? (.floating (.finite 0)) = some .lt :=
  ⟨⟨fun _ h => Option.some.inj h ▸ .inr (by decide), nofun⟩, by decide⟩

/-! ## Comparing bounds of another type

The expression of a stats-only field returns the date 2024-10-04, but its `data-type` is `timestamp`. -/

def day : Value := .integral 20000

def dayAsTimestamp : Value := .integral 1728000000000000

/-- The statistics of a region file that has only this date. -/
def dayStats (type : IcebergType) (bound : Value) : FieldStats :=
  { fieldId := 4, type, lowerBound := some bound, upperBound := some bound, tightBounds := none, valueCount := none
    nullValueCount := none, nanValueCount := none, avgValueSizeInBytes := none }

/-- A filter for all dates up to this one matches, but the file would be skipped if the date in the filter was compared
with the timestamp in the bounds. It is not skipped if the date in the filter is converted. -/
theorem unconverted_bound_skips_row :
    let stats := dayStats (.primitive .timestamp) dayAsTimestamp
    ValueRange.Contains { lower := none, upper := some day } day ∧
      statsMayContain stats { lower := none, upper := some day } = false ∧
        PrimitiveType.date.promote .timestamp day = some dayAsTimestamp ∧
          statsMayContain stats { lower := none, upper := some dayAsTimestamp } :=
  ⟨⟨nofun, fun _ h => Option.some.inj h ▸ .inr (by decide)⟩, by decide, rfl, by decide⟩

/-- Bounds that were stored before `data-type` was promoted from `date` are converted when they are read. -/
theorem older_bound_is_converted : (dayStats (.primitive .date) day).readAs (.primitive .timestamp) =
    dayStats (.primitive .timestamp) dayAsTimestamp := rfl

/-! ## Expressions that are not pure

The example of `udf-spec.md` has a function that returns `x + 2` in its first version and `x + 1` in its second version.
Both versions are declared to be deterministic. -/

namespace VersionedFunction

/-- A call of the function with field `1`. The context is the current version. -/
inductive Expr where
  | call

instance : ExpressionLanguage Expr where
  Context := Nat
  references _ := [.id 1]
  resultType _ _ := some (.primitive .int)
  evaluate version _ _ values := (values 1).bind fun
    | .integral x => some (.integral (if version = 1 then x + 2 else x + 1))
    | v => some v

theorem not_pure : ¬ ExpressionLanguage.Pure Expr.call := fun pure => by
  have same := pure (1 : Nat) (2 : Nat) ⟨0, []⟩ (fun _ => some (.integral 0)) _ fun _ _ => rfl
  simp [ExpressionLanguage.evaluate] at same

def schema : Schema := { schemaId := 0, fields := [⟨1, "x", true, .primitive .int⟩] }

def metadata : IndexMetadata Expr :=
  { formatVersion := 1, indexUuid := "index", tableUuid := "table", location := "s3://bucket/index", lastUpdatedMs := 0
    indexType := "scalar", identityFields := [⟨1, 1⟩], schemas := [schema]
    statsFields := [{ fieldId := 2, type := .exprValue, dataType := .primitive .int, expr := .call }]
    orderingKey := [2], properties := [], extracts := [], metadataLog := [], encryptionKeys := [] }

/-- A region file with the row `x`, written with the first version. -/
def region (filePath : Location) (x : Int) : Region :=
  { tracked :=
      { filePath, fileFormat := .parquet, maxOrderingKey := [.integral (x + 2)], recordCount := 1, fileSizeInBytes := 1
        contentStats := none, keyMetadata := none }
    file := { format := .parquet, schema, entries := [[.integral x]], sizeInBytes := 1, encrypted := false }
    entries := [[.integral x]], keys := [[.integral (x + 2)]] }

def data : ExtractData :=
  { schema, tracking := { entries := [], sizeInBytes := 1, encrypted := false }
    regions := [region "s3://bucket/row-1.parquet" 1, region "s3://bucket/row-2.parquet" 2] }

/-- Looks up the row `x` with a version of the function. -/
def lookup (version : Nat) (x : Int) : Option (List IndexEntry) :=
  (orderingKey? (Expr := Expr) version metadata schema [.integral x]).map (data.lookup (Expr := Expr) version metadata)

/-- The row `2` is found with the first version. -/
theorem same_version_finds_row : lookup 1 2 = some [[.integral 2]] := rfl

/-- With the second version, the lookup reads the region file of the row `1` and misses the row `2`. -/
theorem other_version_misses_row : lookup 2 2 = some [] := rfl

end VersionedFunction

/-! ## Promoting a date that is out of range -/

/-- A date that is out of the range of the timestamp type cannot be read after it is promoted. -/
theorem out_of_range_date_not_readable :
    let old : List Field := [⟨1, "d", true, .primitive .date⟩]
    let new : List Field := [⟨1, "d", true, .primitive .timestamp⟩]
    let entry : IndexEntry := [.integral 2000000000]
    FieldsEvolveTo old new ∧ fieldsAdmit old entry ∧ promoteFields old new entry = none :=
  ⟨⟨rfl, rfl, id, .inr ⟨_, rfl, rfl⟩, trivial⟩, rfl, rfl⟩

end Iceberg.Index
