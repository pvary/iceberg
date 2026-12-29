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

import Iceberg.Index.Proofs.Lookup

/-!
# Proofs: Range Filters and Pruning

A scan returns exactly the index entries of the live rows for which its filter is true, if it skips region files by:

* `max_ordering_key`, for a range of ordering keys or key prefixes: `range_scan_exact`. The scan can stop at the first
  region file that is above the range. Ranges can also split an index into shards that are loaded separately:
  `shards_cover_index`. A range of a column is such a range, if the first field of the ordering key is an order
  preserving expression of the column: `column_range_is_key_range`.
* The bounds in `content_stats`, for a range of values of any field: `stats_scan_exact`, `column_stats_scan_exact`.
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
    ScanIsExact metadata data.schema snapshot (regionsInRange range none data.regions) filter := by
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
    ∃ live, snapshot.liveRows.mapM (indexEntry? metadata data.schema) = some live ∧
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
theorem mayContain_of_contains {stats : FieldStats} {values : List Value} (describes : stats.Describes values)
    {range : ValueRange} {v : Value} (mem : v ∈ values) (contains : range.Contains v) :
    statsMayContain stats range := by
  simp only [statsMayContain, Bool.and_eq_true, Bool.not_eq_true', Option.any_eq_false, beq_eq_false_iff_ne]
  constructor
  · intro max hm bound hb lt
    have values_below := (describes.upper_bound max hm).2.2 v mem
    rcases contains.lower bound hb with h | h <;> cases beyond_bound (by simp) values_below lt h
  · intro min hm bound hb gt
    have values_above := (describes.lower_bound min hm).2.2 v mem
    rcases contains.upper bound hb with h | h <;> cases beyond_bound (by simp) values_above gt h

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

/-- A scan that skips region files by the bounds of a field is exact. The field can be any stored field or stats-only
field that has a value for every index entry. -/
theorem stats_scan_exact {context : Context Expr} {metadata : IndexMetadata Expr} {extract : Extract}
    {data : ExtractData} {table : Table} {snapshot : Snapshot} (wf : metadata.WellFormed)
    (valid : data.Valid context metadata extract) (indexes : data.Indexes table metadata extract snapshot)
    (reader : Context Expr) (id : FieldId) (range : ValueRange) (filter : IndexEntry → Bool)
    (has_value : ∀ r ∈ data.regions, ∀ entry ∈ r.entries, (fieldValue? reader metadata data.schema entry id).isSome)
    (in_range : ∀ entry v, fieldValue? reader metadata data.schema entry id = some v → filter entry →
      range.Contains v) :
    ScanIsExact metadata data.schema snapshot (data.regions.filter (Region.mayContain id range)) filter := by
  refine scan_exact indexes (filter_skips fun r hr entry he hf => ?_)
  unfold Region.mayContain
  cases found : r.tracked.contentStats.bind fun stats => stats.find? (·.fieldId == id) with
  | none => rfl
  | some field =>
    obtain ⟨stats, hs, find⟩ := Option.bind_eq_some_iff.mp found
    have same_id : field.fieldId = id := by simpa using List.find?_some find
    have same (entry : IndexEntry) := congrFun (fieldValue_same_in_every_context wf reader context data.schema entry) id
    simp only [same] at has_value in_range
    obtain ⟨values, map, _⟩ := mapM_isSome (has_value r hr)
    obtain ⟨v, mem, hv⟩ := mem_of_mapM_left map he
    have describes := (valid.regions_valid r hr).stats_describe_entries stats hs field (List.mem_of_find?_eq_some find)
      values (same_id ▸ map)
    exact mayContain_of_contains describes mem (in_range entry v hv hf)

/-- A scan that skips region files by the bounds of a stored column is exact. -/
theorem column_stats_scan_exact {context : Context Expr} {metadata : IndexMetadata Expr} {extract : Extract}
    {data : ExtractData} {files : Files Expr} {table : Table} {snapshot : Snapshot} (wf : metadata.WellFormed)
    (read : readExtract context metadata files extract = some data) (valid : data.Valid context metadata extract)
    (indexes : data.Indexes table metadata extract snapshot) (reader : Context Expr) {id : FieldId} {field : Field}
    (stored : data.schema.singleValuedField? id = some field) (range : ValueRange) (filter : IndexEntry → Bool)
    (in_range : ∀ entry v, fieldValue? reader metadata data.schema entry id = some v → filter entry →
      range.Contains v) :
    ScanIsExact metadata data.schema snapshot (data.regions.filter (Region.mayContain id range)) filter :=
  stats_scan_exact wf valid indexes reader id range filter
    (fun r hr entry he =>
      stored_field_has_value wf (read_schema_and_keys read).1 stored reader
        ((valid.regions_valid r hr).entries_conform entry he))
    in_range

end Iceberg.Index
