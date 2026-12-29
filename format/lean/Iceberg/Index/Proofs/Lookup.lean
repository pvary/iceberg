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
* A batch lookup returns the same as separate lookups, and reads every region file at most once:
  `batch_lookup_same_as_lookups`, `batch_lookup_reads_each_file_once`.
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

theorem region_key_le_max [LawfulExpressionLanguage Expr] (wf : metadata.WellFormed)
    (read : readExtract context metadata files extract = some data)
    (valid : data.Valid context metadata extract) : ∀ region ∈ data.regions, ∀ key ∈ region.keys,
      compareKeys key key = some .eq ∧ keyLE key region.tracked.maxOrderingKey := by
  intro region hr key hk
  obtain ⟨hs, keys⟩ := read_schema_and_keys read
  obtain ⟨entry, he, h⟩ := mem_of_mapM_right (keys region hr) hk
  have region_valid := valid.regions_valid region hr
  have self := orderingKey_self wf hs (region_valid.entries_conform entry he) h
  exact ⟨self, keyLE_max region_valid hk self⟩

/-- All index entries that share an ordering key are in the same region file. -/
theorem same_key_same_region [LawfulExpressionLanguage Expr] (wf : metadata.WellFormed)
    (read : readExtract context metadata files extract = some data)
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

/-- Every index entry of a region file has one of the keys of the file, for every reader. -/
theorem entry_key (wf : metadata.WellFormed) (read : readExtract context metadata files extract = some data)
    (reader : Context Expr) : ∀ region ∈ data.regions, ∀ entry ∈ region.entries,
      ∃ k ∈ region.keys, orderingKey? reader metadata data.schema entry = some k := by
  intro region hr entry he
  rw [orderingKey_same_in_every_context wf reader context]
  exact mem_of_mapM_left ((read_schema_and_keys read).2 region hr) he

theorem hasKey_some {reader : Context Expr} {schema : Schema} {key : OrderingKey} {entry : IndexEntry}
    (h : hasKey reader metadata schema key entry) : orderingKey? reader metadata schema entry = some key := by
  obtain ⟨k, hk, eq⟩ := (Option.any_eq_true _ _).mp h
  exact keyOrder.eq (beq_iff_eq.mp eq) ▸ hk

theorem mem_keys_of_hasKey (wf : metadata.WellFormed) (read : readExtract context metadata files extract = some data)
    (reader : Context Expr) {key : OrderingKey} : ∀ region ∈ data.regions, ∀ entry ∈ region.entries,
      hasKey reader metadata data.schema key entry → key ∈ region.keys := by
  intro region hr entry he h
  obtain ⟨k, hk, same⟩ := entry_key wf read reader region hr entry he
  exact Option.some.inj (same.symm.trans (hasKey_some h)) ▸ hk

/-- A lookup returns the same index entries as reading all region files. -/
theorem lookup_eq_scan [LawfulExpressionLanguage Expr] (wf : metadata.WellFormed)
    (read : readExtract context metadata files extract = some data) (valid : data.Valid context metadata extract)
    (reader : Context Expr) (key : OrderingKey) :
    data.lookup reader metadata key = scan data.regions (hasKey reader metadata data.schema key) :=
  scan_of_skips (lookup_skips valid.regions_disjoint
    (fun r hr k hk => (region_key_le_max wf read valid r hr k hk).2) (mem_keys_of_hasKey wf read reader))

open Classical in
/-- A lookup returns exactly the index entries of the live rows with the key, including duplicates.

The reader can use another engine or other function versions than the writer. -/
theorem lookup_exact [LawfulExpressionLanguage Expr] {table : Table} {snapshot : Snapshot} (wf : metadata.WellFormed)
    (read : readExtract context metadata files extract = some data) (valid : data.Valid context metadata extract)
    (indexes : data.Indexes table metadata extract snapshot) (reader : Context Expr) (key : OrderingKey) :
    ∃ live, snapshot.liveRows.mapM (indexEntry? metadata data.schema) = some live ∧
      (data.lookup reader metadata key).Perm
        (live.filter fun entry => orderingKey? reader metadata data.schema entry = some key) := by
  obtain ⟨live, map, perm⟩ := indexes.complete
  refine ⟨live, map, ?_⟩
  rw [lookup_eq_scan wf read valid]
  refine (List.Perm.of_eq (List.filter_congr fun entry mem => ?_)).trans (perm.filter _)
  obtain ⟨region, hr, he⟩ := List.mem_flatMap.mp mem
  refine Bool.eq_iff_iff.mpr ⟨fun h => decide_eq_true (hasKey_some h), fun h => ?_⟩
  obtain ⟨k, hk, same⟩ := entry_key wf read reader region hr entry he
  obtain rfl := Option.some.inj (same.symm.trans (of_decide_eq_true h))
  simp [hasKey, same, (region_key_le_max wf read valid region hr _ hk).1]

open Classical in
/-- A lookup returns nothing exactly if no live row has the key. -/
theorem lookup_missing_row [LawfulExpressionLanguage Expr] {table : Table} {snapshot : Snapshot}
    (wf : metadata.WellFormed)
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

/-! ## Batch lookups -/

theorem filter_or_perm {α : Type} {p q : α → Bool} : ∀ {l : List α}, (∀ a ∈ l, p a → q a = false) →
    (l.filter p ++ l.filter q).Perm (l.filter fun a => p a || q a)
  | [], _ => .nil
  | a :: l, exclusive => by
    have rest := filter_or_perm fun b hb => exclusive b (.tail _ hb)
    cases hp : p a with
    | true => simpa [hp, exclusive a (.head _) hp] using rest
    | false =>
      cases hq : q a with
      | true => simpa [hp, hq] using List.perm_middle.trans (rest.cons a)
      | false => simpa [hp, hq] using rest

/-- Splitting a scan into parts returns the same elements, if no element is in two parts. -/
theorem split_perm {α κ : Type} {part : κ → α → Bool} {l : List α} : ∀ {parts : List κ}, parts.Nodup →
    (∀ a ∈ l, ∀ k k', part k a → part k' a → k = k') →
      (parts.flatMap fun k => l.filter (part k)).Perm (l.filter fun a => parts.any (part · a))
  | [], _, _ => by simp
  | k :: parts, distinct, unique => by
    obtain ⟨not_mem, distinct⟩ := List.nodup_cons.mp distinct
    refine ((split_perm distinct unique).append_left _).trans ((filter_or_perm fun a ha hk => ?_).trans (.of_eq ?_))
    · refine List.any_eq_false.mpr fun k' mem hk' => not_mem (unique a ha k k' hk hk' ▸ mem)
    · simp

/-- A batch lookup skips only region files that have none of the keys. -/
theorem batch_skips {filter : IndexEntry → Bool} {keys : List OrderingKey} : ∀ (regions : List Region)
    (previous : Option OrderingKey), (∀ p ∈ previous, ∀ r ∈ regions, ∀ key ∈ r.keys, keyLT p key) →
    (regions.Pairwise fun a b => ∀ key ∈ b.keys, keyLT a.tracked.maxOrderingKey key) →
    (∀ r ∈ regions, ∀ key ∈ r.keys, keyLE key r.tracked.maxOrderingKey) →
    (∀ r ∈ regions, ∀ entry ∈ r.entries, filter entry → ∃ key ∈ keys, key ∈ r.keys) →
    OnlySkips filter regions (regionsForKeys keys previous regions)
  | [], _, _, _, _, _ => .nil
  | region :: regions, previous, after_previous, disjoint, bounded, matching => by
    have rest := batch_skips (keys := keys) regions (some region.tracked.maxOrderingKey)
      (fun p hp r hr => Option.some.inj hp ▸ (List.pairwise_cons.mp disjoint).1 r hr)
      (List.pairwise_cons.mp disjoint).2 (fun r hr => bounded r (.tail _ hr)) fun r hr => matching r (.tail _ hr)
    simp only [regionsForKeys]
    split
    · exact .keep rest
    · rename_i unneeded
      refine .skip (fun entry he => Bool.eq_false_iff.mpr fun hf => unneeded ?_) rest
      obtain ⟨key, mem, hk⟩ := matching region (.head _) entry he hf
      refine List.any_eq_true.mpr ⟨key, mem, ?_⟩
      rw [bounded region (.head _) key hk, Bool.true_and, Option.all_eq_true]
      exact fun p hp => after_previous p hp region (.head _) key hk

/-- A batch lookup returns the same index entries as looking up the keys one by one. -/
theorem batch_lookup_same_as_lookups [LawfulExpressionLanguage Expr] (wf : metadata.WellFormed)
    (read : readExtract context metadata files extract = some data) (valid : data.Valid context metadata extract)
    (reader : Context Expr) {keys : List OrderingKey} (distinct : keys.Nodup) :
    (data.batchLookup reader metadata keys).Perm (keys.flatMap (data.lookup reader metadata)) := by
  have skips := batch_skips (keys := keys)
    (filter := fun entry => keys.any fun key => hasKey reader metadata data.schema key entry) data.regions none nofun
    valid.regions_disjoint (fun r hr k hk => (region_key_le_max wf read valid r hr k hk).2) fun r hr entry he h => by
      obtain ⟨key, mem, h⟩ := List.any_eq_true.mp h
      exact ⟨key, mem, mem_keys_of_hasKey wf read reader r hr entry he h⟩
  rw [ExtractData.batchLookup, scan_of_skips skips, funext (lookup_eq_scan wf read valid reader)]
  refine (split_perm (part := hasKey reader metadata data.schema) distinct fun entry _ k k' h h' => ?_).symm
  exact Option.some.inj ((hasKey_some h).symm.trans (hasKey_some h'))

theorem countP_lt {α : Type} {p q : α → Bool} {l : List α} (weaker : ∀ a, p a → q a) {a : α} (mem : a ∈ l)
    (hq : q a) (hp : p a = false) : l.countP p + 1 ≤ l.countP q := by
  induction l with
  | nil => cases mem
  | cons b l ih =>
    rw [List.countP_cons, List.countP_cons]
    rcases List.mem_cons.mp mem with rfl | mem
    · have := List.countP_mono_left (l := l) fun x _ => weaker x
      simp only [hq, hp, ite_true, Bool.false_eq_true, ite_false]; omega
    · have := ih mem
      have := weaker b
      cases hb : p b <;> cases hb' : q b <;> simp_all <;> omega

/-- A batch lookup reads at most one region file per key, and no region file twice. It never reads more than separate
lookups, and less if several keys are in the same region file. -/
theorem batch_lookup_reads_each_file_once (valid : data.Valid context metadata extract) (keys : List OrderingKey) :
    (regionsForKeys keys none data.regions).Sublist data.regions ∧
      (regionsForKeys keys none data.regions).length ≤ keys.length := by
  have sublist : ∀ (regions : List Region) (previous : Option OrderingKey),
      (regionsForKeys keys previous regions).Sublist regions := by
    intro regions
    induction regions with
    | nil => exact fun _ => .slnil
    | cons region regions ih =>
      intro previous
      simp only [regionsForKeys]
      split
      · exact (ih _).cons_cons _
      · exact (ih _).cons _
  -- Every region file that is read uses up a key, because the following region files need greater keys
  have count : ∀ (regions : List Region) (previous : Option OrderingKey),
      (∀ p ∈ previous, ∀ r ∈ regions, keyLT p r.tracked.maxOrderingKey) →
      (regions.Pairwise fun a b => keyLT a.tracked.maxOrderingKey b.tracked.maxOrderingKey) →
        (regionsForKeys keys previous regions).length ≤ keys.countP fun key => previous.all (keyLT · key) := by
    intro regions
    induction regions with
    | nil => intros; simp [regionsForKeys]
    | cons region regions ih =>
      intro previous after ordered
      obtain ⟨later, ordered⟩ := List.pairwise_cons.mp ordered
      have rest := ih (some region.tracked.maxOrderingKey) (fun p hp r hr => Option.some.inj hp ▸ later r hr) ordered
      have weaker (key : OrderingKey) (h : (some region.tracked.maxOrderingKey).all (keyLT · key)) :
          previous.all (keyLT · key) := by
        rw [Option.all_eq_true] at h ⊢
        exact fun p hp => keyLT_iff.mpr
          (keyOrder.trans (keyLT_iff.mp (after p hp region (.head _))) (keyLT_iff.mp (h _ rfl)))
      simp only [regionsForKeys]
      split
      · rename_i needed
        obtain ⟨key, mem, h⟩ := List.any_eq_true.mp needed
        obtain ⟨le, above⟩ := Bool.and_eq_true_iff.mp h
        have used : (some region.tracked.maxOrderingKey).all (keyLT · key) = false := by
          cases lt : keyLT region.tracked.maxOrderingKey key with
          | false => simpa using lt
          | true => rw [not_keyLE_of_keyLT lt] at le; cases le
        have := countP_lt weaker mem above used
        rw [List.length_cons]; omega
      · exact Nat.le_trans rest (List.countP_mono_left fun key _ => weaker key)
  have ordered := valid.regions_disjoint.imp_of_mem
    (S := fun a b => keyLT a.tracked.maxOrderingKey b.tracked.maxOrderingKey) fun _ hb h =>
      h _ (List.mem_of_getLast? (valid.regions_valid _ hb).max_ordering_key)
  exact ⟨sublist _ _, by simpa using count data.regions none nofun ordered⟩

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
