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

import Iceberg.Index.Proofs.Values

/-!
# Proofs: Lookups

* A scan can skip region files that have no matching index entry: `scan_exact`.
* All index entries that share an ordering key are next to each other, in one region file: `same_key_contiguous`,
  `same_key_same_region`.
* A lookup returns exactly the index entries of the live rows with the key: `lookup_exact`. It is empty if there is no
  such row: `lookup_missing_row`.
* A lookup can seek in a sorted region file, and stop at the first index entry that does not have the key:
  `sorted_region_file_read_in_one_run`.
* The record counts in the tracking file add up to the number of live rows: `record_counts_add_up`.
-/

open Iceberg.ExpressionLanguage (Context)

namespace Iceberg.Index

/-! ## Skipping region files -/

/-- Whether `kept` are the region files that remain after skipping some that have no matching index entry. -/
inductive OnlySkips (filter : IndexEntry → Bool) : List Region → List Region → Prop where
  | nil : OnlySkips filter [] []
  | keep {region : Region} {regions kept : List Region} : OnlySkips filter regions kept →
      OnlySkips filter (region :: regions) (region :: kept)
  | skip {region : Region} {regions kept : List Region} : (∀ entry ∈ region.entries, filter entry = false) →
      OnlySkips filter regions kept → OnlySkips filter (region :: regions) kept

/-- A scan that skips region files without matching index entries returns the same index entries. -/
theorem scan_of_skips {filter : IndexEntry → Bool} {regions kept : List Region}
    (skips : OnlySkips filter regions kept) : scan kept filter = scan regions filter := by
  induction skips with
  | nil => rfl
  | keep _ ih => simp only [scan, List.flatMap_cons, List.filter_append] at ih ⊢; rw [ih]
  | @skip region _ _ no_match _ ih =>
    have nothing : region.entries.filter filter = [] := List.filter_eq_nil_iff.mpr fun e mem => by simp [no_match e mem]
    simp only [scan, List.flatMap_cons, List.filter_append] at ih ⊢
    rw [ih, nothing, List.nil_append]

theorem skip_all {filter : IndexEntry → Bool} : ∀ {regions : List Region},
    (∀ region ∈ regions, ∀ entry ∈ region.entries, filter entry = false) → OnlySkips filter regions []
  | [], _ => .nil
  | _ :: _, no_match => .skip (no_match _ (.head _)) (skip_all fun region mem => no_match region (.tail _ mem))

/-- A scan is exact if it only skips region files without matching index entries. -/
theorem scan_exact {Expr : Type} {table : Table} {metadata : IndexMetadata Expr} {extract : Extract}
    {snapshot : Snapshot} {data : ExtractData} (indexes : data.Indexes table metadata extract snapshot)
    {filter : IndexEntry → Bool} {kept : List Region} (skips : OnlySkips filter data.regions kept) :
    ScanIsExact metadata data.schema snapshot kept filter := by
  obtain ⟨live, map, perm⟩ := indexes.complete
  exact ⟨live, map, scan_of_skips skips ▸ perm.filter _⟩

/-! ## Ordering keys of region files -/

variable {Expr : Type} [ExpressionLanguage Expr] {context : Context Expr} {metadata : IndexMetadata Expr}
  {files : Files Expr} {extract : Extract} {data : ExtractData}

/-- The maximum ordering key of a region file is an inclusive upper bound. -/
theorem keyLE_max {schema : Schema} {region : Region} (valid : region.Valid context metadata schema)
    {key : OrderingKey} (hk : key ∈ region.keys) (self : compareKeys key key = some .eq) :
    keyLE key region.tracked.maxOrderingKey := by
  obtain ⟨keys, split⟩ := List.getLast?_eq_some_iff.mp valid.max_ordering_key
  rw [split] at hk
  rcases List.mem_append.mp hk with before | last
  · have ordered := valid.entries_ordered
    rw [split] at ordered
    exact (List.pairwise_append.mp ordered).2.2 key before _ (.head _)
  · obtain rfl := List.mem_singleton.mp last
    exact keyLE_iff.mpr (.inr self)

/-- Index entries that share an ordering key are next to each other: every entry between them has the same key. -/
theorem same_key_contiguous {schema : Schema} {region : Region} (valid : region.Valid context metadata schema)
    {i j k : Nat} (hij : i < j) (hjk : j < k) (hk : k < region.keys.length) (same : region.keys[i] = region.keys[k]) :
    region.keys[j] = region.keys[i] := by
  have ordered := List.pairwise_iff_getElem.mp valid.entries_ordered
  have after := ordered j k (by omega) hk hjk
  rw [← same] at after
  exact eq_of_keyLE after (ordered i j (by omega) (by omega) hij)

variable [LawfulExpressionLanguage Expr]

theorem region_key_le_max (wf : metadata.WellFormed) (read : readExtract context metadata files extract = some data)
    (valid : data.Valid context metadata extract) : ∀ region ∈ data.regions, ∀ key ∈ region.keys,
      compareKeys key key = some .eq ∧ keyLE key region.tracked.maxOrderingKey := by
  intro region hr key hk
  obtain ⟨hs, keys⟩ := read_schema_and_keys read
  obtain ⟨entry, he, h⟩ := mem_of_mapM_right (keys region hr) hk
  have region_valid := valid.regions_valid region hr
  have self := orderingKey_self wf hs (region_valid.entries_conform entry he) h
  exact ⟨self, keyLE_max region_valid hk self⟩

/-- All index entries that share an ordering key are in the same region file. -/
theorem same_key_same_region (wf : metadata.WellFormed) (read : readExtract context metadata files extract = some data)
    (valid : data.Valid context metadata extract) {i j : Nat} (hi : i < data.regions.length)
    (hj : j < data.regions.length) {key : OrderingKey} (ki : key ∈ data.regions[i].keys)
    (kj : key ∈ data.regions[j].keys) : i = j := by
  have separate {i j : Nat} (hi : i < data.regions.length) (hj : j < data.regions.length)
      (ki : key ∈ data.regions[i].keys) (kj : key ∈ data.regions[j].keys) : ¬ i < j := fun lt => by
    have le := (region_key_le_max wf read valid _ (List.getElem_mem hi) key ki).2
    rw [not_keyLE_of_keyLT (List.pairwise_iff_getElem.mp valid.regions_disjoint i j hi hj lt key kj)] at le
    cases le
  exact Nat.le_antisymm (Nat.not_lt.mp (separate hj hi kj ki)) (Nat.not_lt.mp (separate hi hj ki kj))

/-! ## Lookups -/

/-- A lookup skips only region files that do not have the key. -/
theorem lookup_skips {filter : IndexEntry → Bool} {key : OrderingKey} : ∀ {regions : List Region},
    (regions.Pairwise fun a b => ∀ k ∈ b.keys, keyLT a.tracked.maxOrderingKey k) →
    (∀ region ∈ regions, ∀ k ∈ region.keys, keyLE k region.tracked.maxOrderingKey) →
    (∀ region ∈ regions, ∀ entry ∈ region.entries, filter entry → key ∈ region.keys) →
    OnlySkips filter regions (regionFor? regions key).toList
  | [], _, _, _ => .nil
  | region :: regions, disjoint, bounded, has_key => by
    obtain ⟨later, rest⟩ := List.pairwise_cons.mp disjoint
    unfold regionFor?
    rw [List.find?_cons]
    split
    · rename_i covers
      -- Later region files have only greater keys
      refine .keep (skip_all fun r hr entry he => Bool.eq_false_iff.mpr fun matching => ?_)
      rw [not_keyLE_of_keyLT (later r hr key (has_key r (.tail _ hr) entry he matching))] at covers
      cases covers
    · rename_i too_small
      refine .skip (fun entry he => Bool.eq_false_iff.mpr fun matching => ?_)
        (lookup_skips rest (fun r hr => bounded r (.tail _ hr)) fun r hr => has_key r (.tail _ hr))
      rw [bounded region (.head _) key (has_key region (.head _) entry he matching)] at too_small
      cases too_small

open Classical in
/-- A lookup returns exactly the index entries of the live rows with the key, including duplicates.

The reader can use another engine or other function versions than the writer. -/
theorem lookup_exact {table : Table} {snapshot : Snapshot} (wf : metadata.WellFormed)
    (read : readExtract context metadata files extract = some data) (valid : data.Valid context metadata extract)
    (indexes : data.Indexes table metadata extract snapshot) (reader : Context Expr) (key : OrderingKey) :
    ∃ live, snapshot.liveRows.mapM (indexEntry? metadata data.schema) = some live ∧
      (data.lookup reader metadata key).Perm
        (live.filter fun entry => orderingKey? reader metadata data.schema entry = some key) := by
  have key_of_entry {region : Region} (hr : region ∈ data.regions) {entry : IndexEntry} (he : entry ∈ region.entries) :
      ∃ k ∈ region.keys, orderingKey? reader metadata data.schema entry = some k := by
    rw [orderingKey_same_in_every_context wf reader context]
    exact mem_of_mapM_left ((read_schema_and_keys read).2 region hr) he
  have has_key {region : Region} (hr : region ∈ data.regions) {entry : IndexEntry} (he : entry ∈ region.entries) :
      hasKey reader metadata data.schema key entry =
        decide (orderingKey? reader metadata data.schema entry = some key) := by
    obtain ⟨k, hk, h⟩ := key_of_entry hr he
    have self := (region_key_le_max wf read valid region hr k hk).1
    simp only [hasKey, h, Option.any_some, Option.some.injEq]
    exact Bool.eq_iff_iff.mpr ⟨fun eq => decide_eq_true (keyOrder.eq (beq_iff_eq.mp eq)),
      fun eq => beq_iff_eq.mpr (of_decide_eq_true eq ▸ self)⟩
  have skips := lookup_skips (filter := hasKey reader metadata data.schema key) (key := key) valid.regions_disjoint
    (fun r hr k hk => (region_key_le_max wf read valid r hr k hk).2) fun r hr entry he matching => by
      obtain ⟨k, hk, h⟩ := key_of_entry hr he
      rw [has_key hr he, decide_eq_true_iff, h] at matching
      exact Option.some.inj matching ▸ hk
  obtain ⟨live, map, perm⟩ := indexes.complete
  refine ⟨live, map, ?_⟩
  rw [ExtractData.lookup, scan_of_skips skips]
  refine (List.Perm.of_eq (List.filter_congr fun entry mem => ?_)).trans (perm.filter _)
  obtain ⟨region, hr, he⟩ := List.mem_flatMap.mp mem
  exact has_key hr he

open Classical in
/-- A lookup returns nothing exactly if no live row has the key. -/
theorem lookup_missing_row {table : Table} {snapshot : Snapshot} (wf : metadata.WellFormed)
    (read : readExtract context metadata files extract = some data) (valid : data.Valid context metadata extract)
    (indexes : data.Indexes table metadata extract snapshot) (reader : Context Expr) (key : OrderingKey) :
    data.lookup reader metadata key = [] ↔
      ∀ row ∈ snapshot.liveRows, ∀ entry, indexEntry? metadata data.schema row = some entry →
        orderingKey? reader metadata data.schema entry ≠ some key := by
  obtain ⟨live, map, perm⟩ := lookup_exact wf read valid indexes reader key
  constructor
  · intro empty row hr entry he same
    rw [empty] at perm
    obtain ⟨entry', mem, he'⟩ := mem_of_mapM_left map hr
    obtain rfl := Option.some.inj (he.symm.trans he')
    exact List.filter_eq_nil_iff.mp perm.nil_eq.symm entry mem (decide_eq_true same)
  · intro missing
    have none : live.filter (fun entry => orderingKey? reader metadata data.schema entry = some key) = [] := by
      refine List.filter_eq_nil_iff.mpr fun entry mem => ?_
      obtain ⟨row, hr, he⟩ := mem_of_mapM_right map mem
      simpa using missing row hr entry he
    exact (none ▸ perm).eq_nil

/-! ## Reading a sorted region file -/

/-- Reading one run of a sorted list finds every match. `less` and `matching` are about the same key. -/
theorem run_eq_filter {α : Type} {less matching : α → Bool} : ∀ {l : List α},
    l.Pairwise (fun a b => (less b → less a) ∧ (matching b → less a ∨ matching a)) →
    (∀ a ∈ l, less a → matching a = false) → (l.dropWhile less).takeWhile matching = l.filter matching
  | [], _, _ => rfl
  | a :: l, sorted, exclusive => by
    obtain ⟨later, rest⟩ := List.pairwise_cons.mp sorted
    have ih := run_eq_filter rest fun b hb => exclusive b (.tail _ hb)
    cases smaller : less a with
    | true =>
      rw [List.dropWhile_cons_of_pos smaller, ih, List.filter_cons_of_neg (by simp [exclusive a (.head _) smaller])]
    | false =>
      have none_smaller : l.dropWhile less = l := by
        cases l with
        | nil => rfl
        | cons b l =>
          refine List.dropWhile_cons_of_neg fun h => ?_
          rw [(later b (.head _)).1 h] at smaller; cases smaller
      rw [List.dropWhile_cons_of_neg (by simp [smaller])]
      cases found : matching a with
      | true => rw [List.takeWhile_cons_of_pos found, List.filter_cons_of_pos found, ← ih, none_smaller]
      | false =>
        rw [List.takeWhile_cons_of_neg (by simp [found]), List.filter_cons_of_neg (by simp [found]), eq_comm]
        refine List.filter_eq_nil_iff.mpr fun b hb h => ?_
        rcases (later b hb).2 h with h | h
        · rw [h] at smaller; cases smaller
        · rw [h] at found; cases found

theorem pairwise_of_keys {α : Type} {f : α → Option OrderingKey} {p : OrderingKey → OrderingKey → Prop} : ∀ {l : List α}
    {keys : List OrderingKey}, l.mapM f = some keys → keys.Pairwise p →
      l.Pairwise fun a b => ∃ ka kb, f a = some ka ∧ f b = some kb ∧ p ka kb
  | [], _, _, _ => .nil
  | a :: l, _, map, sorted => by
    obtain ⟨k, ks, hk, hks, rfl⟩ := mapM_cons_some map
    obtain ⟨later, rest⟩ := List.pairwise_cons.mp sorted
    refine List.pairwise_cons.mpr ⟨fun b hb => ?_, pairwise_of_keys hks rest⟩
    obtain ⟨kb, mem, h⟩ := mem_of_mapM_left hks hb
    exact ⟨k, kb, hk, h, later kb mem⟩

omit [LawfulExpressionLanguage Expr] in
/-- Because a region file is sorted, a lookup can seek to the first index entry that is not smaller, and stop at the
first one that does not have the key. It finds the same index entries as reading the whole file. -/
theorem sorted_region_file_read_in_one_run (wf : metadata.WellFormed)
    (read : readExtract context metadata files extract = some data) (valid : data.Valid context metadata extract)
    (reader : Context Expr) (key : OrderingKey) {region : Region} (hr : region ∈ data.regions) :
    readRun reader metadata data.schema key region =
      region.entries.filter (hasKey reader metadata data.schema key) := by
  have keys := (read_schema_and_keys read).2 region hr
  have same : orderingKey? context metadata data.schema = orderingKey? reader metadata data.schema :=
    funext fun entry => orderingKey_same_in_every_context wf context reader data.schema entry
  rw [same] at keys
  refine run_eq_filter ((pairwise_of_keys keys (valid.regions_valid region hr).entries_ordered).imp ?_) ?_
  · rintro a b ⟨ka, kb, ha, hb, le⟩
    simp only [hasSmallerKey, hasKey, ha, hb, Option.any_some, beq_iff_eq]
    refine ⟨keyLT_of_keyLE_of_keyLT le, fun eq => ?_⟩
    rw [keyOrder.eq eq] at le
    exact (keyLE_iff.mp le).imp_left keyLT_iff.mpr
  · intro a _ smaller
    simp only [hasSmallerKey, hasKey] at smaller ⊢
    cases h : orderingKey? reader metadata data.schema a with
    | none => rfl
    | some k => rw [h, Option.any_some, keyLT_iff] at smaller; simp [smaller]

/-! ## Counting rows -/

omit [LawfulExpressionLanguage Expr] in
/-- The record counts in the tracking file add up to the number of live rows. This is a cheap check for an extract that
misses rows or has too many. -/
theorem record_counts_add_up {table : Table} {snapshot : Snapshot}
    (read : readExtract context metadata files extract = some data) (valid : data.Valid context metadata extract)
    (indexes : data.Indexes table metadata extract snapshot) :
    (data.tracking.entries.map (·.recordCount)).sum = snapshot.liveRows.length := by
  obtain ⟨live, map, perm⟩ := indexes.complete
  rw [← length_of_mapM map, ← perm.length_eq, List.length_flatMap]
  have regions := (readExtract_some read).2.2
  have counts : ∀ {tracked : List TrackingFileEntry} {regions : List Region},
      tracked.mapM (readRegion context metadata files data.schema) = some regions →
        (∀ r ∈ regions, r.tracked.recordCount = r.file.entries.length) →
          tracked.map (·.recordCount) = regions.map (·.entries.length) := by
    intro tracked
    induction tracked with
    | nil => intro regions h _; simp at h; subst h; rfl
    | cons t tracked ih =>
      intro regions h count
      obtain ⟨r, rs, hr, hrs, rfl⟩ := mapM_cons_some h
      obtain ⟨_, rfl, entries, _⟩ := readRegion_some hr
      rw [List.map_cons, List.map_cons, ih hrs fun x hx => count x (.tail _ hx), count r (.head _),
        length_of_mapM entries]
  rw [counts regions fun r hr => (valid.regions_valid r hr).record_count]

end Iceberg.Index
