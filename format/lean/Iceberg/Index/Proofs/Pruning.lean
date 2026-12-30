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

import Iceberg.Index.Proofs.Evolution
import Iceberg.Index.Proofs.Lookup

/-!
# Proofs: Range Filters and Pruning

A scan returns exactly the index entries of the live rows for which its filter is true, if it skips region files by:

* `max_ordering_key`, for a range of ordering keys or key prefixes: `range_scan_exact`. The scan can stop at the first
  region file that is above the range. Ranges can also split an index into shards that are loaded separately:
  `shards_cover_index`. A range of a column is such a range, if the first field of the ordering key is an order
  preserving expression of the column: `column_range_is_key_range`.
* The bounds in `content_stats`, for a range of values of any field: `stats_scan_exact`. The bounds can be stored as
  another type than the values of the field, or as an earlier type.
-/

open Iceberg.ExpressionLanguage (Context)

namespace Iceberg.Index

/-! ## Skipping by `max_ordering_key` -/

/-- A range scan skips only region files that have no key in the range, although it stops early. -/
theorem range_skips (range : KeyRange) (filter : IndexEntry → Bool) : ∀ (regions : List Region)
    (previous : Option OrderingKey), (∀ p ∈ previous, ∀ r ∈ regions, ∀ key ∈ r.keys, keyLT p key) →
    (regions.Pairwise fun a b => ∀ key ∈ b.keys, keyLT a.tracked.maxOrderingKey key) →
    (∀ r ∈ regions, ∀ key ∈ r.keys, keyLE key r.tracked.maxOrderingKey) →
    (∀ r ∈ regions, ∀ entry ∈ r.entries, filter entry → ∃ key ∈ r.keys, range.Contains key) →
    OnlySkips filter regions (regionsInRange range previous regions)
  | [], _, _, _, _, _ => .nil
  | region :: regions, previous, after_previous, disjoint, bounded, matching => by
    have rest := range_skips range filter regions (some region.tracked.maxOrderingKey)
      (fun p hp r hr => Option.some.inj hp ▸ (List.pairwise_cons.mp disjoint).1 r hr)
      (List.pairwise_cons.mp disjoint).2 (fun r hr => bounded r (.tail _ hr)) fun r hr => matching r (.tail _ hr)
    simp only [regionsInRange]
    split
    · rename_i above
      obtain ⟨p, hp, above⟩ := (Option.any_eq_true _ _).mp above
      obtain ⟨bound, hb, above⟩ := (Option.any_eq_true _ _).mp above
      -- The keys of all following region files are above the range
      refine skip_all fun r hr entry he => Bool.eq_false_iff.mpr fun hf => ?_
      obtain ⟨key, hk, contains⟩ := matching r hr entry he hf
      have le := keyLE_iff.mpr (.inl (keyLT_iff.mp (after_previous p hp r hr key hk)))
      have lt := keyLT_of_keyLT_of_keyLE above (keyLE_take le bound.length)
      have le := contains.upper bound hb
      rw [not_keyLE_of_keyLT lt] at le; cases le
    · split
      · rename_i below
        obtain ⟨bound, hb, below⟩ := (Option.any_eq_true _ _).mp below
        refine .skip (fun entry he => Bool.eq_false_iff.mpr fun hf => ?_) rest
        obtain ⟨key, hk, contains⟩ := matching region (.head _) entry he hf
        have lt := keyLT_of_keyLE_of_keyLT (keyLE_take (bounded region (.head _) key hk) bound.length) below
        have le := contains.lower bound hb
        rw [not_keyLE_of_keyLT lt] at le; cases le
      · exact .keep rest

/-- A range scan is exact: region files outside of the range have no row for which the filter is true.

The filter can check more than the range, such as exclusive bounds or other columns. -/
theorem range_scan_exact {Expr : Type} [ExpressionLanguage Expr] [LawfulExpressionLanguage Expr]
    {context : Context Expr} {metadata : IndexMetadata Expr} {files : Files Expr} {extract : Extract}
    {data : ExtractData} {table : Table} {snapshot : Snapshot} (wf : metadata.WellFormed)
    (read : readExtract context metadata files extract = some data) (valid : data.Valid context metadata extract)
    (indexes : data.Indexes table metadata extract snapshot) (reader : Context Expr) (range : KeyRange)
    (filter : IndexEntry → Bool)
    (in_range : ∀ entry key, orderingKey? reader metadata data.schema entry = some key → filter entry →
      range.Contains key) :
    ScanIsExact table metadata data.schema snapshot (regionsInRange range none data.regions) filter := by
  refine scan_exact indexes (range_skips range filter _ none nofun valid.regions_disjoint
    (fun r hr key hk => (region_key_le_max wf read valid r hr key hk).2) fun r hr entry he hf => ?_)
  obtain ⟨key, hk, h⟩ := mem_of_mapM_left ((read_schema_and_keys read).2 r hr) he
  exact ⟨key, hk, in_range entry key (orderingKey_same_in_every_context wf reader context _ _ ▸ h) hf⟩

/-- Shards together return exactly the index entries of all live rows, and every index entry is in one shard only. Each
shard reads only the region files in its range.

A shard can be the part of the index that one writer or reader handles. -/
theorem shards_cover_index {Expr : Type} [ExpressionLanguage Expr] [LawfulExpressionLanguage Expr]
    {context : Context Expr} {metadata : IndexMetadata Expr} {files : Files Expr} {extract : Extract}
    {data : ExtractData} {table : Table} {snapshot : Snapshot} (wf : metadata.WellFormed)
    (read : readExtract context metadata files extract = some data) (valid : data.Valid context metadata extract)
    (indexes : data.Indexes table metadata extract snapshot) (reader : Context Expr) {Shard : Type} [DecidableEq Shard]
    (shardOf : OrderingKey → Shard) (range : Shard → KeyRange) {shards : List Shard} (distinct : shards.Nodup)
    (assigned : ∀ region ∈ data.regions, ∀ key ∈ region.keys,
      shardOf key ∈ shards ∧ (range (shardOf key)).Contains key) :
    ∃ live, indexEntries? table metadata data.schema snapshot = some live ∧
      (shards.flatMap (data.scanShard reader metadata shardOf range)).Perm live := by
  obtain ⟨live, map, perm⟩ := indexes.complete
  refine ⟨live, map, .trans ?_ perm⟩
  let part (shard : Shard) (entry : IndexEntry) : Bool :=
    (orderingKey? reader metadata data.schema entry).any fun key => shardOf key = shard
  have scan_all (shard : Shard) :
      data.scanShard reader metadata shardOf range shard = scan data.regions (part shard) := by
    refine scan_of_skips (range_skips (range shard) _ _ none nofun valid.regions_disjoint
      (fun r hr key hk => (region_key_le_max wf read valid r hr key hk).2) fun r hr entry he h => ?_)
    obtain ⟨key, hk, same⟩ := entry_key wf read reader r hr entry he
    have in_shard : shardOf key = shard := by simpa [same] using h
    exact ⟨key, hk, in_shard ▸ (assigned r hr key hk).2⟩
  rw [funext scan_all]
  refine (split_perm distinct fun entry _ k k' h h' => ?_).trans (.of_eq (List.filter_eq_self.mpr fun entry mem => ?_))
  · obtain ⟨key, same, h⟩ := (Option.any_eq_true _ _).mp h
    simp only [part, same, Option.any_some, decide_eq_true_eq] at h h'
    exact h.symm.trans h'
  · obtain ⟨region, hr, he⟩ := List.mem_flatMap.mp mem
    obtain ⟨key, hk, same⟩ := entry_key wf read reader region hr entry he
    exact List.any_eq_true.mpr ⟨shardOf key, (assigned region hr key hk).1, by simp [part, same]⟩

variable {Expr : Type} [ExpressionLanguage Expr]

theorem valueLE_iff {a b : Value} : valueLE a b ↔ a.order? b = some .lt ∨ a.order? b = some .eq := by
  simp [valueLE]

/-- If the first field of the ordering key is an order preserving expression of a column, a range of the column is a
range of ordering key prefixes. The bounds are the results of the expression for the bounds of the column. -/
theorem column_range_is_key_range {metadata : IndexMetadata Expr} (wf : metadata.WellFormed) {schema : Schema}
    {field : StatsField Expr} (stats_only : field ∈ metadata.statsFields) {others : List FieldId}
    (first : metadata.orderingKey = field.fieldId :: others) (reader : Context Expr) {column : FieldId}
    (order_preserving : OrderPreserving reader schema field.expr column) {low high low' high' : Value}
    (hl : evaluateFor reader schema field.expr column low = some low')
    (hh : evaluateFor reader schema field.expr column high = some high') {entry : IndexEntry} {key : OrderingKey}
    (hk : orderingKey? reader metadata schema entry = some key) {v : Value}
    (hv : fieldValueOf column schema.fields entry = some v) (above : valueLE low v) (below : valueLE v high) :
    KeyRange.Contains { lower := some [low'], upper := some [high'] } key := by
  rw [orderingKey?, first] at hk
  obtain ⟨result, rest, hr, _, rfl⟩ := mapM_cons_some hk
  simp only [fieldValue?, statsField_of_mem wf.stats_field_ids_unique stats_only] at hr
  have single {a b : Value} (h : valueLE a b) : keyLE [a] [b] := by
    rcases valueLE_iff.mp h with h | h <;> simp [keyLE, keyLT, compareKeys, h]
  constructor <;> intro bound hb <;> obtain rfl := Option.some.inj hb
  · exact single (order_preserving _ _ _ _ _ _ (by simp) hv hl hr above)
  · exact single (order_preserving _ _ _ _ _ _ hv (by simp) hr hh below)

/-! ## Skipping by `content_stats` -/

theorem number_is_position {a : FloatValue} {n : Int × Rat} (h : a.number? = some n) :
    (Value.floating a).isNaN = false ∧ a.position.1 = n := by
  rcases a with negative | negative | _ | _ <;> try cases negative
  all_goals simp_all [FloatValue.number?, FloatValue.position, Value.isNaN]

/-- Floating point values that are not equal in filters compare like their positions. -/
theorem float_compare {a b : FloatValue} {result : Ordering} (h : a.compare? b = some result) (ne : result ≠ .eq) :
    (∃ n, a.number? = some n) ∧ (∃ n, b.number? = some n) ∧ compareNumbers a.position.1 b.position.1 = result := by
  unfold FloatValue.compare? at h
  cases ha : a.number? <;> cases hb : b.number? <;> simp only [ha, hb, Option.some.injEq, reduceCtorEq] at h
  · exact absurd h.symm ne
  · rw [(number_is_position ha).2, (number_is_position hb).2]
    exact ⟨⟨_, rfl⟩, ⟨_, rfl⟩, h⟩

/-- If a bound of a file is on one side of a value, so is every value of the file that the bound applies to. -/
theorem beyond_bound {v limit bound : Value} {side result : Ordering} (not_eq : side ≠ .eq)
    (hv : v.isNull = false → v.isNaN = false → v.sortOrder? limit ≠ some side.swap)
    (hl : limit.compare? bound = some side) (h : v.compare? bound = some result) : result = side := by
  cases limit <;> cases bound <;> simp only [Value.compare?, Option.some.injEq, reduceCtorEq] at hl <;>
    cases v <;> simp only [Value.compare?, Option.some.injEq, reduceCtorEq] at h <;>
    simp only [Value.isNull, Value.sortOrder?, Value.compare?, ne_eq, Option.some.injEq, forall_const] at hv
  · exact h ▸ natOrder.through not_eq (hv rfl) hl
  · exact h ▸ intOrder.through not_eq (hv rfl) hl
  · rename_i limit bound v
    obtain ⟨_, ⟨n, hn⟩, hl⟩ := float_compare hl not_eq
    -- The value is not NaN, because it can be compared with the bound, which is not NaN
    cases number : v.number? with
    | none => simp [FloatValue.compare?, number, hn] at h
    | some m =>
      obtain ⟨not_nan, position⟩ := number_is_position number
      have compare : compareNumbers v.position.1 bound.position.1 = result := by
        simpa [FloatValue.compare?, number, hn, position, (number_is_position hn).2] using h
      refine compare ▸ numberOrder.through not_eq (fun other => hv not_nan ?_) hl
      rw [FloatValue.order, other]
      cases side <;> first | rfl | exact absurd rfl not_eq
  · exact h ▸ bytesOrder.through not_eq (hv rfl) hl
  · exact h ▸ bytesOrder.through not_eq (hv rfl) hl

/-- Statistics never exclude a range that has a value of the file. -/
theorem mayContain_of_contains {stats : FieldStats} {range : ValueRange} {v : Value}
    (above : ∀ min, stats.lowerBound = some min → v.isNull = false → v.isNaN = false → v.sortOrder? min ≠ some .lt)
    (below : ∀ max, stats.upperBound = some max → v.isNull = false → v.isNaN = false → v.sortOrder? max ≠ some .gt)
    (contains : range.Contains v) : statsMayContain stats range := by
  simp only [statsMayContain, Bool.and_eq_true, Bool.not_eq_true', Option.any_eq_false, beq_eq_false_iff_ne]
  constructor
  · intro max hm bound hb lt
    rcases contains.lower bound hb with h | h <;> cases beyond_bound (by simp) (below max hm) lt h
  · intro min hm bound hb gt
    rcases contains.upper bound hb with h | h <;> cases beyond_bound (by simp) (above min hm) gt h

/-- The same holds if the bounds are read as a type to which their type was promoted. `first` is the value of the file
as the stored type, and `v` as the promoted type. -/
theorem promoted_mayContain {stats : FieldStats} {values : List Value} (describes : stats.Describes values)
    {stored type : PrimitiveType} (stored_type : stats.type = .primitive stored)
    (valid : IcebergType.WidensTo (.primitive stored) (.primitive type)) {range : ValueRange} {first v : Value}
    (mem : first ∈ values) (promoted : (IcebergType.primitive stored).promote (.primitive type) first = some v)
    (contains : range.Contains v) : statsMayContain (stats.readAs (.primitive type)) range := by
  refine mayContain_of_contains (fun min hm not_null not_nan => ?_) (fun max hm not_null not_nan => ?_) contains
  · obtain ⟨bound, hb, hp⟩ := Option.bind_eq_some_iff.mp hm
    obtain ⟨same, null, nan⟩ := promotion_keeps_sort_order valid promoted (stored_type ▸ hp)
    rw [same]
    exact (describes.lower_bound bound hb).2.2 first mem (null ▸ not_null) (nan ▸ not_nan)
  · obtain ⟨bound, hb, hp⟩ := Option.bind_eq_some_iff.mp hm
    obtain ⟨same, null, nan⟩ := promotion_keeps_sort_order valid promoted (stored_type ▸ hp)
    rw [same]
    exact (describes.upper_bound bound hb).2.2 first mem (null ▸ not_null) (nan ▸ not_nan)

theorem filter_skips {keep : Region → Bool} {filter : IndexEntry → Bool} : ∀ {regions : List Region},
    (∀ r ∈ regions, ∀ entry ∈ r.entries, filter entry → keep r) → OnlySkips filter regions (regions.filter keep)
  | [], _ => .nil
  | region :: regions, needed => by
    have rest := filter_skips fun r hr => needed r (.tail _ hr)
    rw [List.filter_cons]
    split
    · exact .keep rest
    · rename_i skipped
      exact .skip (fun entry he => Bool.eq_false_iff.mpr fun hf => skipped (needed region (.head _) entry he hf)) rest

/-- A field with bounds of a primitive type has values of a primitive type. -/
theorem fieldType_primitive {metadata : IndexMetadata Expr} (wf : metadata.WellFormed) {schema : Schema}
    (hs : schema ∈ metadata.schemas) {id : FieldId} {type : PrimitiveType}
    (stats_type : metadata.statsType? schema id = some (.primitive type)) :
    ∃ source, metadata.fieldType? schema id = some (.primitive source) := by
  unfold IndexMetadata.statsType? at stats_type
  unfold IndexMetadata.fieldType?
  cases stats_only : metadata.statsField? id with
  | some field =>
    rw [stats_only] at stats_type
    obtain ⟨source, result_type, widens⟩ :=
      wf.stats_result_type_widens_to_data_type field (List.mem_of_find?_eq_some stats_only) schema hs
    rw [Option.some.inj stats_type] at widens
    rcases widens with rfl | ⟨source, rfl, _⟩
    · exact ⟨type, result_type⟩
    · exact ⟨source, result_type⟩
  | none => rw [stats_only] at stats_type; exact ⟨type, stats_type⟩

/-- A scan that skips region files by the bounds of a field is exact. The field can be any stats-only field, or any
stored field that is not nested in a list or map. `type` is the type of its bounds, and the range has the same type.

The expression of a stats-only field can have no result for some rows. Their region files have no bounds of the field,
so they are not skipped. -/
theorem stats_scan_exact [LawfulExpressionLanguage Expr] {context : Context Expr} {metadata : IndexMetadata Expr}
    {files : Files Expr} {extract : Extract} {data : ExtractData} {table : Table} {snapshot : Snapshot}
    (wf : metadata.WellFormed) (read : readExtract context metadata files extract = some data)
    (valid : data.Valid context metadata extract) (indexes : data.Indexes table metadata extract snapshot)
    (reader : Context Expr) {id : FieldId} {type : PrimitiveType}
    (stats_type : metadata.statsType? data.schema id = some (.primitive type)) (range : ValueRange)
    (filter : IndexEntry → Bool)
    (in_range : ∀ entry, filter entry → (fieldValue? reader metadata data.schema entry id).isSome →
      ∃ v, statsValue? reader metadata data.schema (.primitive type) id entry = some v ∧ range.Contains v) :
    ScanIsExact table metadata data.schema snapshot
      (data.regions.filter (Region.mayContain id (.primitive type) range)) filter := by
  refine scan_exact indexes (filter_skips fun r hr entry he hf => ?_)
  unfold Region.mayContain
  cases found : r.tracked.contentStats.bind fun stats => stats.find? (·.fieldId == id) with
  | none => rfl
  | some field =>
    obtain ⟨stats, hs, find⟩ := Option.bind_eq_some_iff.mp found
    obtain rfl : field.fieldId = id := by simpa using List.find?_some find
    have mem_stats := List.mem_of_find?_eq_some find
    have region_valid := valid.regions_valid r hr
    have schema_mem := (read_schema_and_keys read).1
    obtain ⟨source, source_type⟩ := fieldType_primitive wf schema_mem stats_type
    -- The value of the entry as the stored type
    obtain ⟨values, map, _⟩ := mapM_isSome
      (region_valid.stats_have_values stats hs field mem_stats (by rw [source_type]; rfl))
    obtain ⟨first, mem, stored_value⟩ := mem_of_mapM_left map he
    simp only [statsValue?, source_type, Option.bind_eq_bind, Option.bind_some, Option.bind_eq_some_iff] at stored_value
    obtain ⟨result, has_result, stored_value⟩ := stored_value
    -- The value of the entry as the current type
    simp only [fieldValue_same_in_every_context wf reader context, statsValue?] at in_range
    obtain ⟨v, value, contains⟩ := in_range entry hf (by rw [has_result]; rfl)
    simp only [source_type, has_result, Option.bind_eq_bind, Option.bind_some] at value
    have widens := region_valid.stats_type stats hs field mem_stats _ stats_type
    obtain ⟨stored, stored_type⟩ : ∃ stored, field.type = .primitive stored := by
      rcases widens with same | ⟨stored, same, _⟩
      · exact ⟨type, same.symm⟩
      · exact ⟨stored, same⟩
    rw [stored_type] at widens stored_value
    have admitted := fieldValue_type wf schema_mem (region_valid.entries_conform entry he) source_type has_result
    exact promoted_mayContain (region_valid.stats_describe_entries stats hs field mem_stats values map) stored_type
      widens mem (promote_twice admitted widens stored_value value) contains

end Iceberg.Index
