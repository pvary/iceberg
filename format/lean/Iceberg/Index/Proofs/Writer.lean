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

import Iceberg.Index.Writer
import Iceberg.Index.Proofs.Evolution
import Iceberg.Index.Proofs.Lookup

/-!
# Proofs: Writing an Index

* Splitting keeps all index entries, never separates index entries with the same ordering key, and fills every region
  file but the last one: `split_flatten`, `split_disjoint`, `split_fills_region_files`.
* A writer can always follow the specification: if a snapshot can be indexed, `writeExtract` creates a correct extract
  of it: `writer_creates_correct_extract`.
* The conditions for this are necessary: every snapshot that has a correct extract can be indexed:
  `correct_extract_needs_indexable`.
-/

open Iceberg.ExpressionLanguage (Context)

namespace Iceberg.Index

/-! ## Values of source rows -/

mutual

/-- Whether a value belongs to a type does not depend on nested field IDs. -/
theorem admits_eraseIds : ∀ (type : IcebergType) (required : Bool) (v : Value),
    type.eraseIds.admits required v = type.admits required v
  | .primitive _, _, _ | .variant, _, _ => by simp [IcebergType.eraseIds]
  | .struct fields, _, v => by
    cases v <;> simp [IcebergType.eraseIds, IcebergType.admits, fieldsAdmit_eraseIds fields]
  | .list _ elementRequired element, _, v => by
    have same : element.eraseIds.admits elementRequired = element.admits elementRequired :=
      funext (admits_eraseIds element elementRequired)
    cases v <;> simp [IcebergType.eraseIds, IcebergType.admits, same]
  | .map _ key _ valueRequired value, _, v => by
    have same_key : key.eraseIds.admits true = key.admits true := funext (admits_eraseIds key true)
    have same_value : value.eraseIds.admits valueRequired = value.admits valueRequired :=
      funext (admits_eraseIds value valueRequired)
    cases v <;> simp [IcebergType.eraseIds, IcebergType.admits, same_key, same_value]

theorem fieldsAdmit_eraseIds : ∀ (fields : List Field) (values : List Value),
    fieldsAdmit (eraseFieldIds fields) values = fieldsAdmit fields values
  | [], _ => by simp [eraseFieldIds]
  | ⟨_, _, _, _⟩ :: _, [] => by simp [eraseFieldIds, fieldsAdmit]
  | ⟨_, _, required, type⟩ :: fields, v :: values => by
    simp [eraseFieldIds, fieldsAdmit, admits_eraseIds type required v, fieldsAdmit_eraseIds fields values]

end

theorem admits_required {type : IcebergType} {v : Value} (h : type.admits false v) (not_null : v.isNull = false)
    (required : Bool) : type.admits required v := by
  cases type <;> cases v <;> simp_all [IcebergType.admits, Value.isNull]

theorem metadataColumn_reserved : ∀ column ∈ metadataColumns, maxFieldId < column.id := by decide

variable {Expr : Type} [ExpressionLanguage Expr] {context : Context Expr} {metadata : IndexMetadata Expr}
  {schema : Schema} {table : Table} {snapshot : Snapshot}

/-- Every column of an index entry has a value that belongs to its type. -/
theorem column_has_value (wf : metadata.WellFormed) (hs : schema ∈ metadata.schemas) {source : Schema}
    (matching : MatchesSource metadata.identityFields source schema) {row : Row} (conforms : row.Conforms source)
    (not_null : ∀ identity ∈ metadata.identityFields, maxFieldId < identity.sourceId →
      (row identity.sourceId).isNull = false) {column : Field} (hc : column ∈ schema.fields) :
    ∃ v, (metadata.identityFields.find? (·.fieldId == column.id)).map (fun identity => row identity.sourceId) = some v ∧
      column.type.admits column.required v := by
  have ids := wf.columns_are_identity_columns schema hs
  obtain ⟨identity, hi, same_id⟩ := List.mem_map.mp (ids.mem_iff.mp (List.mem_map_of_mem hc))
  obtain ⟨other, ho, other_id, stores⟩ := matching identity hi
  obtain rfl := eq_of_nodup_map (ids.nodup_iff.mpr wf.identity_field_ids_unique) ho hc (other_id.trans same_id)
  refine ⟨row identity.sourceId, by rw [← same_id, find_of_nodup wf.identity_field_ids_unique hi]; rfl, ?_⟩
  rcases stores with ⟨nested, mem, id, single, same_type, optional⟩ | ⟨metadata_column, mem, id, type, required⟩
  · have admitted := conforms.table_fields nested mem single
    rw [id, ← admits_eraseIds, ← same_type, admits_eraseIds] at admitted
    cases nullable : nested.nullable with
    | true => rw [optional nullable]; simpa [nullable] using admitted
    | false =>
      rw [nullable] at admitted
      cases other.required with
      | true => exact admitted
      | false => exact admits_optional admitted
  · have mem := (List.mem_filter.mp mem).1
    obtain ⟨primitive, hp, same_type⟩ := Option.map_eq_some_iff.mp type
    have admitted := conforms.metadata_columns metadata_column mem primitive hp
    rw [id, same_type] at admitted
    exact admits_required admitted (not_null identity hi (id ▸ metadataColumn_reserved _ mem)) _

theorem fieldsAdmit_of_columns {value : Field → Option Value} : ∀ {fields : List Field} {values : List Value},
    fields.mapM value = some values →
      (∀ column ∈ fields, ∀ v, value column = some v → column.type.admits column.required v) →
        fieldsAdmit fields values
  | [], _, h, _ => by simp at h; subst h; rfl
  | ⟨_, _, _, _⟩ :: _, _, h, admitted => by
    obtain ⟨v, vs, hv, hvs, rfl⟩ := mapM_cons_some h
    simp only [fieldsAdmit, Bool.and_eq_true]
    exact ⟨admitted _ (.head _) v hv, fieldsAdmit_of_columns hvs fun column mem => admitted column (.tail _ mem)⟩

/-- Every live row has an index entry that conforms to the extract schema. -/
theorem row_has_entry (wf : metadata.WellFormed) (hs : schema ∈ metadata.schemas) {source : Schema}
    (matching : MatchesSource metadata.identityFields source schema) {row : Row} (conforms : row.Conforms source)
    (not_null : ∀ identity ∈ metadata.identityFields, maxFieldId < identity.sourceId →
      (row identity.sourceId).isNull = false) :
    ∃ entry, indexEntry? metadata schema row = some entry ∧ fieldsAdmit schema.fields entry := by
  have has_value {column : Field} (hc : column ∈ schema.fields) :=
    column_has_value wf hs matching conforms not_null hc
  obtain ⟨entry, map, _⟩ := mapM_isSome (l := schema.fields)
    (f := fun column => (metadata.identityFields.find? (·.fieldId == column.id)).map fun identity =>
      row identity.sourceId) fun column hc => by obtain ⟨_, hv, _⟩ := has_value hc; rw [hv]; rfl
  refine ⟨entry, map, fieldsAdmit_of_columns map fun column hc v hv => ?_⟩
  obtain ⟨_, hv', admitted⟩ := has_value hc
  exact Option.some.inj (hv'.symm.trans hv) ▸ admitted

/-! ## Reading a file with the schema that it was written with -/

theorem mapM_eq_map {α β : Type} {f : α → Option β} {g : α → β} : ∀ {l : List α}, (∀ a ∈ l, f a = some (g a)) →
    l.mapM f = some (l.map g)
  | [], _ => rfl
  | a :: l, h => by
    simp [List.mapM_cons, h a (.head _), mapM_eq_map fun x hx => h x (.tail _ hx)]

theorem mapM_self {α : Type} {f : α → Option α} {l : List α} (h : ∀ a ∈ l, f a = some a) : l.mapM f = some l := by
  rw [mapM_eq_map (g := id) h, List.map_id]

mutual

theorem promote_self : ∀ (type : IcebergType) (required : Bool) (v : Value), type.admits required v →
    type.promote type v = some v
  | type, _, .null, _ => promote_null type type
  | .primitive type, _, v, _ => by
    cases type <;> cases v <;> simp [IcebergType.promote, PrimitiveType.promote]
  | .variant, _, v, _ => by cases v <;> simp [IcebergType.promote]
  | .struct fields, _, .struct values, h => by
    simp only [IcebergType.admits] at h
    simp [IcebergType.promote, promoteFields_self fields values h]
  | .list _ elementRequired element, _, .list values, h => by
    simp only [IcebergType.admits, List.all_eq_true] at h
    simp [IcebergType.promote, mapM_self fun v mem => promote_self element elementRequired v (h v mem)]
  | .map _ key _ valueRequired value, _, .map keys values, h => by
    simp only [IcebergType.admits, Bool.and_eq_true, List.all_eq_true] at h
    simp [IcebergType.promote, mapM_self fun v mem => promote_self key true v (h.1.2 v mem),
      mapM_self fun v mem => promote_self value valueRequired v (h.2 v mem)]
  | .struct _, _, .boolean _, h | .struct _, _, .integral _, h | .struct _, _, .floating _, h
  | .struct _, _, .string _, h | .struct _, _, .bytes _, h | .struct _, _, .encoded _, h | .struct _, _, .list _, h
  | .struct _, _, .map _ _, h | .list .., _, .boolean _, h | .list .., _, .integral _, h | .list .., _, .floating _, h
  | .list .., _, .string _, h | .list .., _, .bytes _, h | .list .., _, .encoded _, h | .list .., _, .struct _, h
  | .list .., _, .map _ _, h | .map .., _, .boolean _, h | .map .., _, .integral _, h | .map .., _, .floating _, h
  | .map .., _, .string _, h | .map .., _, .bytes _, h | .map .., _, .encoded _, h | .map .., _, .struct _, h
  | .map .., _, .list _, h => by simp [IcebergType.admits] at h

theorem promoteFields_self : ∀ (fields : List Field) (values : List Value), fieldsAdmit fields values →
    promoteFields fields fields values = some values
  | [], [], _ => rfl
  | [], _ :: _, h => by simp [fieldsAdmit] at h
  | ⟨_, _, _, _⟩ :: _, [], h => by simp [fieldsAdmit] at h
  | ⟨_, _, required, type⟩ :: fields, v :: values, h => by
    simp only [fieldsAdmit, Bool.and_eq_true] at h
    simp [promoteFields, promote_self type required v h.1, promoteFields_self fields values h.2]

end

/-! ## Ordering keys -/

/-- An index entry has an ordering key if the expressions in `ordering-key` have a result. -/
theorem entry_has_key (wf : metadata.WellFormed) (hs : schema ∈ metadata.schemas) {entry : IndexEntry}
    (conform : fieldsAdmit schema.fields entry)
    (has_value : ∀ field ∈ metadata.statsFields, field.fieldId ∈ metadata.orderingKey →
      (fieldValue? context metadata schema entry field.fieldId).isSome) :
    ∃ key, orderingKey? context metadata schema entry = some key := by
  have value (id : FieldId) (hi : id ∈ metadata.orderingKey) :
      (fieldValue? context metadata schema entry id).isSome := by
    obtain ⟨type, ht, _⟩ := wf.ordering_key_primitive id hi schema hs
    cases stats : metadata.statsField? id with
    | some field =>
      have same : field.fieldId = id := by simpa using List.find?_some stats
      exact same ▸ has_value field (List.mem_of_find?_eq_some stats) (same ▸ hi)
    | none =>
      unfold IndexMetadata.fieldType? at ht
      rw [stats] at ht
      obtain ⟨_, stored, _⟩ := Option.map_eq_some_iff.mp ht
      exact stored_field_has_value wf hs stored context conform
  obtain ⟨key, map, _⟩ := mapM_isSome value
  exact ⟨key, map⟩

/-- Any two ordering keys of an index can be compared. -/
theorem keys_comparable [LawfulExpressionLanguage Expr] (wf : metadata.WellFormed) (hs : schema ∈ metadata.schemas)
    {a b : IndexEntry} (ha : fieldsAdmit schema.fields a) (hb : fieldsAdmit schema.fields b) {ka kb : OrderingKey}
    (hka : orderingKey? context metadata schema a = some ka) (hkb : orderingKey? context metadata schema b = some kb) :
    keyLE ka kb ∨ keyLE kb ka := by
  have comparable : ∀ (ids : List FieldId) (ka kb : OrderingKey), (∀ id ∈ ids, id ∈ metadata.orderingKey) →
      ids.mapM (fieldValue? context metadata schema a) = some ka →
        ids.mapM (fieldValue? context metadata schema b) = some kb → (compareKeys ka kb).isSome := by
    intro ids
    induction ids with
    | nil => intro ka kb _ hka hkb; simp at hka hkb; subst hka hkb; rfl
    | cons id ids ih =>
      intro ka kb mem hka hkb
      obtain ⟨va, _, hva, hvas, rfl⟩ := mapM_cons_some hka
      obtain ⟨vb, _, hvb, hvbs, rfl⟩ := mapM_cons_some hkb
      obtain ⟨type, ht, ordered, admits_a⟩ := fieldValue_admits wf hs ha (mem id (.head _)) hva
      obtain ⟨type', ht', _, admits_b⟩ := fieldValue_admits wf hs hb (mem id (.head _)) hvb
      obtain rfl : type = type' := by simpa using ht.symm.trans ht'
      simp only [compareKeys]
      split
      · exact ih _ _ (fun x hx => mem x (.tail _ hx)) hvas hvbs
      · exact order_isSome type ordered va vb admits_a admits_b
  obtain ⟨order, h⟩ := Option.isSome_iff_exists.mp (comparable _ ka kb (fun _ h => h) hka hkb)
  cases order with
  | lt => exact .inl (keyLE_iff.mpr (.inl h))
  | eq => exact .inl (keyLE_iff.mpr (.inr h))
  | gt => exact .inr (keyLE_iff.mpr (.inl (by rw [keyOrder.swap ka kb, h]; rfl)))

theorem keyLE_trans {a b c : OrderingKey} (hab : keyLE a b) (hbc : keyLE b c) : keyLE a c := by
  rcases keyLE_iff.mp hbc with lt | eq
  · exact keyLE_iff.mpr (.inl (keyLT_iff.mp (keyLT_of_keyLE_of_keyLT hab (keyLT_iff.mpr lt))))
  · exact keyOrder.eq eq ▸ hab

/-! ## Sorting -/

theorem insert_perm (entry : KeyedEntry) : ∀ entries, (insertByKey entry entries).Perm (entry :: entries)
  | [] => .refl _
  | next :: rest => by
    unfold insertByKey
    split
    · exact .refl _
    · exact ((insert_perm entry rest).cons next).trans (.swap _ _ _)

theorem sort_perm : ∀ entries, (sortByKey entries).Perm entries
  | [] => .refl _
  | entry :: rest => (insert_perm entry _).trans ((sort_perm rest).cons entry)

theorem insert_sorted (entry : KeyedEntry) : ∀ {entries : List KeyedEntry},
    (∀ other ∈ entries, keyLE entry.1 other.1 ∨ keyLE other.1 entry.1) →
      (entries.Pairwise fun a b => keyLE a.1 b.1) → (insertByKey entry entries).Pairwise fun a b => keyLE a.1 b.1
  | [], _, _ => List.pairwise_singleton _ _
  | next :: rest, comparable, sorted => by
    obtain ⟨later, sorted_rest⟩ := List.pairwise_cons.mp sorted
    unfold insertByKey
    split
    · rename_i before
      refine List.pairwise_cons.mpr ⟨fun other mem => ?_, sorted⟩
      rcases List.mem_cons.mp mem with rfl | mem
      · exact before
      · exact keyLE_trans before (later other mem)
    · rename_i not_before
      refine List.pairwise_cons.mpr
        ⟨fun other mem => ?_, insert_sorted entry (fun other mem => comparable other (.tail _ mem)) sorted_rest⟩
      rcases List.mem_cons.mp ((insert_perm entry rest).mem_iff.mp mem) with rfl | mem
      · exact (comparable next (.head _)).resolve_left not_before
      · exact later other mem

/-- Sorting puts index entries in index order, if their ordering keys can be compared. -/
theorem sort_sorted : ∀ {entries : List KeyedEntry},
    (∀ a ∈ entries, ∀ b ∈ entries, keyLE a.1 b.1 ∨ keyLE b.1 a.1) →
      (sortByKey entries).Pairwise fun a b => keyLE a.1 b.1
  | [], _ => .nil
  | entry :: rest, comparable =>
    insert_sorted entry (fun other mem => comparable entry (.head _) other (.tail _ ((sort_perm rest).mem_iff.mp mem)))
      (sort_sorted fun a ha b hb => comparable a (.tail _ ha) b (.tail _ hb))

/-! ## Splitting -/

/-- Region files have exactly the sorted index entries, in the same order. -/
theorem split_flatten (target : Nat) : ∀ (current rest : List KeyedEntry),
    (splitByKey target current rest).flatten = current ++ rest
  | current, [] => by cases current <;> simp [splitByKey]
  | current, next :: rest => by
    unfold splitByKey
    split
    · rw [List.flatten_cons, split_flatten target [next] rest]; rfl
    · rw [split_flatten target (current ++ [next]) rest]; simp

theorem split_not_empty (target : Nat) : ∀ (current rest : List KeyedEntry),
    ∀ region ∈ splitByKey target current rest, region ≠ []
  | current, [], region, h => by
    cases current <;> simp [splitByKey] at h
    subst h; simp
  | current, next :: rest, region, h => by
    unfold splitByKey at h
    split at h
    · rename_i full
      rcases List.mem_cons.mp h with rfl | h
      · rintro rfl; simp at full
      · exact split_not_empty target [next] rest region h
    · exact split_not_empty target (current ++ [next]) rest region h

/-- Every index entry of a region file is after the last index entry of all earlier region files, so index entries with
the same ordering key are never separated. -/
theorem split_disjoint (target : Nat) : ∀ (current rest : List KeyedEntry),
    ((current ++ rest).Pairwise fun a b => keyLE a.1 b.1) →
      (splitByKey target current rest).Pairwise fun a b => ∀ last ∈ a.getLast?, ∀ entry ∈ b, keyLT last.1 entry.1
  | current, [], _ => by cases current <;> simp [splitByKey]
  | current, next :: rest, sorted => by
    unfold splitByKey
    split
    · rename_i full
      have sorted_rest := (List.pairwise_append.mp sorted).2.1
      refine List.pairwise_cons.mpr
        ⟨fun region hr last hl entry he => ?_, split_disjoint target [next] rest sorted_rest⟩
      have changes : keyLT last.1 next.1 := by
        have full := (Bool.and_eq_true _ _ ▸ full).2
        rw [Option.mem_def.mp hl] at full
        exact full
      have mem : entry ∈ [next] ++ rest := split_flatten target [next] rest ▸ List.mem_flatten_of_mem hr he
      rcases List.mem_cons.mp mem with rfl | mem
      · exact changes
      · exact keyLT_of_keyLT_of_keyLE changes ((List.pairwise_cons.mp sorted_rest).1 entry mem)
    · exact split_disjoint target (current ++ [next]) rest (by simpa using sorted)

/-- Every region file has at least the target number of index entries, except the last one. -/
theorem split_fills_region_files (target : Nat) : ∀ (current rest : List KeyedEntry),
    ∀ region ∈ (splitByKey target current rest).dropLast, target ≤ region.length
  | current, [], region, h => by cases current <;> simp [splitByKey] at h
  | current, next :: rest, region, h => by
    unfold splitByKey at h
    split at h
    · rename_i full
      have not_empty : splitByKey target [next] rest ≠ [] := fun empty => by
        have flatten := split_flatten target [next] rest
        simp [empty] at flatten
      rw [List.dropLast_cons_of_ne_nil not_empty] at h
      rcases List.mem_cons.mp h with rfl | h
      · simp at full; exact full.1
      · exact split_fills_region_files target [next] rest region h
    · exact split_fills_region_files target (current ++ [next]) rest region h

/-! ## The new extract -/

/-- A region file as it is read back. -/
def writtenRegion (choices : WriterChoices) (schema : Schema) (split : List KeyedEntry × Nat) : Region :=
  { tracked := (writeRegion choices schema split.1 split.2).1
    file := (writeRegion choices schema split.1 split.2).2
    entries := split.1.map (·.2)
    keys := split.1.map (·.1) }

/-- What the proofs need to know about the index entries of a region file. -/
structure Sound (context : Context Expr) (metadata : IndexMetadata Expr) (schema : Schema)
    (entries : List KeyedEntry) : Prop where
  not_empty : entries ≠ []
  conform : ∀ entry ∈ entries, fieldsAdmit schema.fields entry.2
  keys : ∀ entry ∈ entries, orderingKey? context metadata schema entry.2 = some entry.1
  sorted : entries.Pairwise fun a b => keyLE a.1 b.1

theorem written_region_valid [LawfulExpressionLanguage Expr] (wf : metadata.WellFormed) (hs : schema ∈ metadata.schemas)
    {choices : WriterChoices} (absolute : ∀ i, isAbsolute (choices.regionFile i)) {entries : List KeyedEntry}
    (sound : Sound context metadata schema entries) (position : Nat) :
    (writtenRegion choices schema (entries, position)).Valid context metadata schema where
  file_path_absolute := absolute position
  file_format := rfl
  record_count := rfl
  file_size := rfl
  schema_not_newer := schemaEvolvesTo_refl schema
  ordering_key_values_unchanged := by
    intro field _ hi pair hp
    have same : pair.1 = pair.2 ∧ pair.1 ∈ entries.map (·.2) := by
      obtain ⟨i, hi, rfl⟩ := List.getElem_of_mem hp
      simp only [writtenRegion, writeRegion, List.getElem_zip, true_and]
      exact List.getElem_mem _
    obtain ⟨entry, he, eq⟩ := List.mem_map.mp same.2
    have conform := eq ▸ sound.conform entry he
    rw [← same.1]
    obtain ⟨type, ht, _⟩ := wf.ordering_key_primitive field.fieldId hi schema hs
    simp only [promotedFieldValue?, writtenRegion, writeRegion, ht, Option.bind_eq_bind, Option.bind_some]
    cases hv : fieldValue? context metadata schema pair.1 field.fieldId with
    | none => rfl
    | some v =>
      obtain ⟨type', ht', _, admitted⟩ := fieldValue_admits wf hs conform hi hv
      obtain rfl : type = type' := by simpa using ht.symm.trans ht'
      exact promote_self _ _ v admitted
  file_entries_conform := by
    intro entry he
    obtain ⟨_, mem, rfl⟩ := List.mem_map.mp he
    exact sound.conform _ mem
  entries_conform := by
    intro entry he
    obtain ⟨_, mem, rfl⟩ := List.mem_map.mp he
    exact sound.conform _ mem
  entries_ordered := List.pairwise_map.mpr sound.sorted
  max_ordering_key := by
    simp [writtenRegion, writeRegion, List.getLast?_eq_some_getLast sound.not_empty]
  stats_unique := nofun
  stats_fields_exist := nofun
  stats_have_values := nofun
  stats_describe_entries := nofun

/-- A region file that was written can be read back. -/
theorem read_written_region {choices : WriterChoices} {files : Files Expr} {entries : List KeyedEntry}
    (sound : Sound context metadata schema entries) {position : Nat}
    (stored : files.region? (choices.regionFile position) = some (writeRegion choices schema entries position).2) :
    readRegion context metadata files schema (writeRegion choices schema entries position).1 =
      some (writtenRegion choices schema (entries, position)) := by
  have read : (entries.map (·.2)).mapM (promoteFields schema.fields schema.fields) = some (entries.map (·.2)) :=
    mapM_self fun entry he => by
      obtain ⟨_, mem, rfl⟩ := List.mem_map.mp he
      exact promoteFields_self _ _ (sound.conform _ mem)
  have keys : (entries.map (·.2)).mapM (orderingKey? context metadata schema) = some (entries.map (·.1)) := by
    rw [List.mapM_map]
    exact mapM_eq_map sound.keys
  have path : (writeRegion choices schema entries position).1.filePath = choices.regionFile position := rfl
  simp only [readRegion, path, stored, Option.bind_eq_bind, Option.bind_some]
  simp only [writeRegion, read, keys, Option.bind_some]
  rfl

omit [ExpressionLanguage Expr] in
/-- Every region file is stored at its own location. -/
theorem region_stored {choices : WriterChoices} (valid : choices.Valid metadata snapshot)
    {split : List (List KeyedEntry)} (files : Files Expr) {entries : List KeyedEntry} {position : Nat}
    (mem : (entries, position) ∈ split.zipIdx) :
    ((writeFiles choices schema snapshot split).store metadata files).region? (choices.regionFile position) =
      some (writeRegion choices schema entries position).2 := by
  have other_file := valid.tracking_file_unique position
  have found : (writeFiles choices schema snapshot split).regions.find?
      (·.1.filePath == choices.regionFile position) = some (writeRegion choices schema entries position) := by
    cases found : (writeFiles choices schema snapshot split).regions.find?
        (·.1.filePath == choices.regionFile position) with
    | none =>
      have not_found := List.find?_eq_none.mp found _ (List.mem_map_of_mem mem)
      exact absurd (beq_self_eq_true _) not_found
    | some region =>
      obtain ⟨⟨entries', position'⟩, mem', rfl⟩ := List.mem_map.mp (List.mem_of_find?_eq_some found)
      have same_path := List.find?_some found
      obtain rfl := valid.region_files_unique _ _ (beq_iff_eq.mp same_path)
      have at_position : split[position']? = some entries := List.mem_zipIdx_iff_getElem?.mp mem
      have at_position' : split[position']? = some entries' := List.mem_zipIdx_iff_getElem?.mp mem'
      obtain rfl := Option.some.inj (at_position.symm.trans at_position')
      rfl
  have not_tracking : choices.regionFile position ≠
      metadata.trackingLocation (writeFiles choices schema snapshot split).extract := other_file
  simp only [Files.region?, NewExtract.store, ite_eq_right not_tracking, found]

/-- An extract is correct for every way to sort the index entries and to split them between ordering keys. -/
theorem written_files_correct [LawfulExpressionLanguage Expr] (wf : metadata.WellFormed)
    (hs : schema ∈ metadata.schemas) (indexable : Indexable context table metadata schema snapshot)
    {choices : WriterChoices} (valid : choices.Valid metadata snapshot) (files : Files Expr)
    {split : List (List KeyedEntry)} (sound : ∀ entries ∈ split, Sound context metadata schema entries)
    (disjoint : split.Pairwise fun a b => ∀ last ∈ a.getLast?, ∀ entry ∈ b, keyLT last.1 entry.1)
    {live : List IndexEntry} (hlive : snapshot.liveRows.mapM (indexEntry? metadata schema) = some live)
    (complete : (split.flatten.map (·.2)).Perm live) :
    (writeFiles choices schema snapshot split).extract.Correct context table metadata
      ((writeFiles choices schema snapshot split).store metadata files) snapshot := by
  have positions : split.zipIdx.map (·.1) = split := by simp
  have sound_at (p : List KeyedEntry × Nat) (hp : p ∈ split.zipIdx) : Sound context metadata schema p.1 :=
    sound p.1 (positions ▸ List.mem_map_of_mem hp)
  have max_key (p : List KeyedEntry × Nat) (hp : p ∈ split.zipIdx) :
      ∃ last ∈ p.1.getLast?, (writeRegion choices schema p.1 p.2).1.maxOrderingKey = last.1 := by
    have last := List.getLast?_eq_some_getLast (sound_at p hp).not_empty
    exact ⟨_, last, by simp [writeRegion, last]⟩
  have disjoint : split.zipIdx.Pairwise fun a b => ∀ last ∈ a.1.getLast?, ∀ entry ∈ b.1, keyLT last.1 entry.1 :=
    List.pairwise_map.mp (positions.symm ▸ disjoint)
  refine ⟨{ schema, tracking := (writeFiles choices schema snapshot split).tracking
            regions := split.zipIdx.map (writtenRegion choices schema) }, ?_, ?_, ?_⟩
  · have schema_found : metadata.schema? schema.schemaId = some schema := find_of_nodup wf.schema_ids_unique hs
    have tracking_found : ((writeFiles choices schema snapshot split).store metadata files).tracking?
        (metadata.trackingLocation (writeFiles choices schema snapshot split).extract) =
          some (writeFiles choices schema snapshot split).tracking := by
      simp [Files.tracking?, NewExtract.store]
    have regions_found : (writeFiles choices schema snapshot split).tracking.entries.mapM
        (readRegion context metadata ((writeFiles choices schema snapshot split).store metadata files) schema) =
          some (split.zipIdx.map (writtenRegion choices schema)) := by
      simp only [writeFiles, List.mapM_map]
      exact mapM_eq_map fun p hp => read_written_region (sound_at p hp) (region_stored valid files hp)
    have schema_id : (writeFiles choices schema snapshot split).extract.extractSchemaId = schema.schemaId := rfl
    simp only [readExtract, schema_id, schema_found, tracking_found, regions_found, Option.bind_eq_bind,
      Option.bind_some, Option.pure_def]
  · refine { tracking_file_size := rfl, regions_valid := ?_, tracking_entries_ordered := ?_, regions_disjoint := ?_ }
    · intro region hr
      obtain ⟨p, hp, rfl⟩ := List.mem_map.mp hr
      exact written_region_valid wf hs valid.region_files_absolute (sound_at p hp) p.2
    · refine List.pairwise_map.mpr (List.pairwise_map.mpr (disjoint.imp_of_mem fun {a b} ha hb after => ?_))
      obtain ⟨last, hl, max⟩ := max_key a ha
      obtain ⟨last', hl', max'⟩ := max_key b hb
      rw [max, max']
      exact after last hl last' (List.mem_of_getLast? hl')
    · refine List.pairwise_map.mpr (disjoint.imp_of_mem fun {a b} ha _ after key hk => ?_)
      obtain ⟨last, hl, max⟩ := max_key a ha
      obtain ⟨entry, he, rfl⟩ := List.mem_map.mp hk
      show keyLT (writeRegion choices schema a.1 a.2).1.maxOrderingKey _
      rw [max]
      exact after last hl entry he
  · refine ⟨rfl, indexable.schema_matches_source, indexable.metadata_columns_not_null, ⟨live, hlive, ?_⟩, ?_, ?_⟩
    · have same : (split.zipIdx.map (writtenRegion choices schema)).flatMap (·.entries) = split.flatten.map (·.2) := by
        have entries : split.map (List.map (·.2)) = split.zipIdx.map fun p => p.1.map (·.2) := by
          exact (congrArg (List.map _) positions).symm.trans List.map_map
        rw [List.flatMap_map, List.map_flatten, entries]
        rfl
      exact same ▸ complete
    · exact fun encrypted => ⟨valid.encrypted encrypted, valid.encrypted encrypted⟩
    · intro encrypted region hr
      obtain ⟨p, _, rfl⟩ := List.mem_map.mp hr
      have encrypted := valid.encrypted encrypted
      exact ⟨by simpa [writtenRegion, writeRegion] using encrypted, encrypted⟩

theorem entries_of_keyed {key? : IndexEntry → Option OrderingKey} : ∀ {entries : List IndexEntry}
    {keyed : List KeyedEntry}, entries.mapM (fun entry => (key? entry).map (·, entry)) = some keyed →
      keyed.map (·.2) = entries
  | [], _, h => by simp at h; subst h; rfl
  | _ :: _, _, h => by
    obtain ⟨_, _, first, rest, rfl⟩ := mapM_cons_some h
    obtain ⟨_, _, rfl⟩ := Option.map_eq_some_iff.mp first
    rw [List.map_cons, entries_of_keyed rest]

/-- A writer can always follow the specification: if a snapshot can be indexed, the new extract is a correct index of
it.

`files` are the files before the writer starts. -/
theorem writer_creates_correct_extract [LawfulExpressionLanguage Expr] (wf : metadata.WellFormed)
    (hs : schema ∈ metadata.schemas) (indexable : Indexable context table metadata schema snapshot)
    (rows_conform : ∀ source ∈ table.schemaOf? snapshot, ∀ row ∈ snapshot.liveRows, row.Conforms source)
    {choices : WriterChoices} (valid : choices.Valid metadata snapshot) (files : Files Expr) :
    ∃ new, writeExtract context metadata schema choices snapshot = some new ∧
      new.extract.Correct context table metadata (new.store metadata files) snapshot := by
  obtain ⟨source, hsource, matching⟩ := indexable.schema_matches_source
  -- Every live row has an index entry with an ordering key
  have row_entry (row : Row) (hr : row ∈ snapshot.liveRows) :=
    row_has_entry wf hs matching (rows_conform source hsource row hr)
      fun identity hi reserved => indexable.metadata_columns_not_null identity hi reserved row hr
  obtain ⟨live, hlive, _⟩ := mapM_isSome (f := indexEntry? metadata schema) (l := snapshot.liveRows)
    fun row hr => by obtain ⟨_, h, _⟩ := row_entry row hr; rw [h]; rfl
  have live_entry (entry : IndexEntry) (he : entry ∈ live) :
      fieldsAdmit schema.fields entry ∧ ∃ key, orderingKey? context metadata schema entry = some key := by
    obtain ⟨row, hr, h⟩ := mem_of_mapM_right hlive he
    obtain ⟨entry', h', conform⟩ := row_entry row hr
    obtain rfl := Option.some.inj (h.symm.trans h')
    exact ⟨conform, entry_has_key wf hs conform (indexable.ordering_key_has_value row hr entry h)⟩
  obtain ⟨keyed, hkeyed, _⟩ := mapM_isSome (l := live)
    (f := fun entry => (orderingKey? context metadata schema entry).map (·, entry))
    fun entry he => by obtain ⟨_, _, h⟩ := live_entry entry he; rw [h]; rfl
  have keyed_entry (entry : KeyedEntry) (he : entry ∈ keyed) :
      entry.2 ∈ live ∧ orderingKey? context metadata schema entry.2 = some entry.1 := by
    obtain ⟨_, mem, h⟩ := mem_of_mapM_right hkeyed he
    obtain ⟨_, hk, rfl⟩ := Option.map_eq_some_iff.mp h
    exact ⟨mem, hk⟩
  -- Sorting and splitting them gives the region files
  have sorted : (sortByKey keyed).Pairwise fun a b => keyLE a.1 b.1 := sort_sorted fun a ha b hb =>
    have ⟨ma, ka⟩ := keyed_entry a ha
    have ⟨mb, kb⟩ := keyed_entry b hb
    keys_comparable wf hs (live_entry _ ma).1 (live_entry _ mb).1 ka kb
  have flatten : (splitByKey choices.targetRecordCount [] (sortByKey keyed)).flatten = sortByKey keyed :=
    split_flatten _ [] _
  refine ⟨writeFiles choices schema snapshot (splitByKey choices.targetRecordCount [] (sortByKey keyed)), ?_,
    written_files_correct wf hs indexable valid files (fun entries h => ?_) (split_disjoint _ [] _ sorted) hlive ?_⟩
  · simp only [writeExtract, hlive, hkeyed, Option.bind_eq_bind, Option.bind_some, Option.pure_def]
  · have mem (entry : KeyedEntry) (he : entry ∈ entries) := keyed_entry entry
      ((sort_perm keyed).mem_iff.mp (flatten ▸ List.mem_flatten_of_mem h he))
    exact ⟨split_not_empty _ _ _ entries h, fun entry he => (live_entry _ (mem entry he).1).1,
      fun entry he => (mem entry he).2, sorted.sublist (flatten ▸ List.sublist_flatten_of_mem h)⟩
  · rw [flatten, ← entries_of_keyed hkeyed]
    exact (sort_perm keyed).map _

/-- The conditions for creating an extract are necessary: a snapshot that has a correct extract can be indexed. -/
theorem correct_extract_needs_indexable {files : Files Expr} {extract : Extract}
    (correct : extract.Correct context table metadata files snapshot) :
    ∃ schema ∈ metadata.schemas, Indexable context table metadata schema snapshot := by
  obtain ⟨data, read, _, indexes⟩ := correct
  obtain ⟨hs, keys⟩ := read_schema_and_keys read
  refine ⟨data.schema, hs, indexes.schema_matches_source, indexes.metadata_columns_not_null, ?_⟩
  intro row hr entry he field _ hi
  obtain ⟨live, map, perm⟩ := indexes.complete
  obtain ⟨entry', mem, he'⟩ := mem_of_mapM_left map hr
  obtain rfl := Option.some.inj (he'.symm.trans he)
  obtain ⟨region, hregion, mem⟩ := List.mem_flatMap.mp (perm.mem_iff.mpr mem)
  obtain ⟨_, _, hk⟩ := mem_of_mapM_left (keys region hregion) mem
  obtain ⟨_, _, hv⟩ := mem_of_mapM_left hk hi
  rw [hv]; rfl

end Iceberg.Index
