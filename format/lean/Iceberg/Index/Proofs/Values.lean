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

import Iceberg.Index.Proofs.Order

/-!
# Proofs: Field Values and Ordering Keys

* A field that is not nested in a list or map has a value for every index entry, and the value belongs to its type:
  `valueOf_field`, `valueOf_isSome`.
* An ID always identifies one field: `statsField_of_mem`, `stored_field_not_stats_only`.
* An ordering key is equal to itself: `orderingKey_self`.
* Every reader and writer computes the same values: `fieldValue_same_in_every_context`.

The file also has the lemmas about lists and about reading an extract that the other proofs share.
-/

open Iceberg.ExpressionLanguage (Context)

namespace Iceberg.Index

/-! ## Lists -/

theorem mapM_cons_some {α β : Type} {f : α → Option β} {a : α} {l : List α} {r : List β}
    (h : (a :: l).mapM f = some r) : ∃ b bs, f a = some b ∧ l.mapM f = some bs ∧ r = b :: bs := by
  simp only [List.mapM_cons, Option.bind_eq_bind, Option.bind_eq_some_iff, Option.pure_def, Option.some.injEq] at h
  obtain ⟨b, hb, bs, hbs, rfl⟩ := h
  exact ⟨b, bs, hb, hbs, rfl⟩

theorem mem_of_mapM_left {α β : Type} {f : α → Option β} {l : List α} {r : List β} (h : l.mapM f = some r) {a : α}
    (ha : a ∈ l) : ∃ b ∈ r, f a = some b := by
  induction l generalizing r with
  | nil => cases ha
  | cons x l ih =>
    obtain ⟨b, bs, hb, hbs, rfl⟩ := mapM_cons_some h
    rcases List.mem_cons.mp ha with rfl | ha
    · exact ⟨b, .head _, hb⟩
    · obtain ⟨b', mem, h⟩ := ih hbs ha
      exact ⟨b', .tail _ mem, h⟩

theorem mem_of_mapM_right {α β : Type} {f : α → Option β} {l : List α} {r : List β} (h : l.mapM f = some r) {b : β}
    (hb : b ∈ r) : ∃ a ∈ l, f a = some b := by
  induction l generalizing r with
  | nil => simp at h; subst h; cases hb
  | cons x l ih =>
    obtain ⟨b', bs, hb', hbs, rfl⟩ := mapM_cons_some h
    rcases List.mem_cons.mp hb with rfl | hb
    · exact ⟨x, .head _, hb'⟩
    · obtain ⟨a, mem, h⟩ := ih hbs hb
      exact ⟨a, .tail _ mem, h⟩

theorem mapM_isSome {α β : Type} {f : α → Option β} {l : List α} (h : ∀ a ∈ l, (f a).isSome) :
    ∃ r, l.mapM f = some r ∧ r.length = l.length := by
  induction l with
  | nil => exact ⟨[], rfl, rfl⟩
  | cons a l ih =>
    obtain ⟨b, hb⟩ := Option.isSome_iff_exists.mp (h a (.head _))
    obtain ⟨r, hr, length⟩ := ih fun x hx => h x (.tail _ hx)
    exact ⟨b :: r, by simp [hb, hr], by simp [length]⟩

theorem length_of_mapM {α β : Type} {f : α → Option β} {l : List α} {r : List β} (h : l.mapM f = some r) :
    r.length = l.length := by
  induction l generalizing r with
  | nil => simp at h; subst h; rfl
  | cons a l ih =>
    obtain ⟨_, bs, _, hbs, rfl⟩ := mapM_cons_some h
    simp [ih hbs]

theorem mapM_congr {α β : Type} {f g : α → Option β} {l : List α} (h : ∀ a ∈ l, f a = g a) : l.mapM f = l.mapM g := by
  induction l with
  | nil => rfl
  | cons a l ih => rw [List.mapM_cons, List.mapM_cons, h a (.head _), ih fun x hx => h x (.tail _ hx)]

theorem eq_of_nodup_map {α β : Type} {f : α → β} {l : List α} (nodup : (l.map f).Nodup) {a b : α} (ha : a ∈ l)
    (hb : b ∈ l) (h : f a = f b) : a = b := by
  obtain ⟨i, hi, rfl⟩ := List.getElem_of_mem ha
  obtain ⟨j, hj, rfl⟩ := List.getElem_of_mem hb
  have same : i = j := (nodup.getElem_inj (hi := by simpa using hi) (hj := by simpa using hj)).mp (by simpa using h)
  subst same; rfl

/-- Finding an element by a unique ID returns that element. -/
theorem find_of_nodup {α β : Type} [BEq β] [LawfulBEq β] {id : α → β} {l : List α}
    (unique : (l.map id).Nodup) {a : α} (mem : a ∈ l) :
    l.find? (id · == id a) = some a := by
  cases found : l.find? (id · == id a) with
  | none => simpa using List.find?_eq_none.mp found a mem
  | some other =>
    have same : id other = id a := by simpa using List.find?_some found
    rw [eq_of_nodup_map unique (List.mem_of_find?_eq_some found) mem same]

/-- Finding an element by a unique ID does not depend on the order of the list. -/
theorem find_of_perm {α β : Type} [BEq β] [LawfulBEq β] {id : α → β} {l l' : List α} (perm : l'.Perm l)
    (unique : (l.map id).Nodup) (b : β) : l'.find? (id · == b) = l.find? (id · == b) := by
  cases found : l.find? (id · == b) with
  | none =>
    exact List.find?_eq_none.mpr fun a mem => List.find?_eq_none.mp found a (perm.mem_iff.mp mem)
  | some a =>
    have same : id a = b := by simpa using List.find?_some found
    subst same
    exact find_of_nodup ((perm.map id).nodup_iff.mpr unique) (perm.mem_iff.mpr (List.mem_of_find?_eq_some found))

/-! ## Values of fields -/

theorem admits_null (type : IcebergType) (required : Bool) : type.admits required .null = !required := by
  cases type <;> rfl

theorem admits_optional {type : IcebergType} {required : Bool} {v : Value} (h : type.admits required v) :
    type.admits false v := by
  cases type <;> cases v <;> simp_all [IcebergType.admits]

/-- Whether every value is null or belongs to the type of its field. -/
def NullableFields : List Field → List Value → Prop
  | [], [] => True
  | ⟨_, _, _, type⟩ :: fields, v :: values => type.admits false v ∧ NullableFields fields values
  | _, _ => False

theorem nullableFields_of_admit : ∀ {fields : List Field} {values : List Value}, fieldsAdmit fields values →
    NullableFields fields values
  | [], [], _ => trivial
  | [], _ :: _, h => by simp [fieldsAdmit] at h
  | ⟨_, _, _, _⟩ :: _, [], h => by simp [fieldsAdmit] at h
  | ⟨_, _, _, _⟩ :: _, _ :: _, h => by
    simp only [fieldsAdmit, Bool.and_eq_true] at h
    exact ⟨admits_optional h.1, nullableFields_of_admit h.2⟩

theorem nullableFields_null : ∀ fields : List Field, NullableFields fields (fields.map fun _ => .null)
  | [] => trivial
  | ⟨_, _, _, type⟩ :: fields => ⟨by rw [admits_null]; rfl, nullableFields_null fields⟩

/-! ### Sub-fields of a `file` -/

theorem subFieldValueOf_field {id : FieldId} {w : Value} : ∀ {subFields : List (String × PrimitiveType)}
    {base : FieldId} {values : List Value}, subFieldValueOf id (assignSubFieldIds base subFields) values = some w →
      subFieldsAdmit subFields values → ∃ f ∈ assignSubFieldIds base subFields, f.id = id ∧ f.type.admits false w
  | [], _, _, h, _ => by simp [assignSubFieldIds, subFieldValueOf] at h
  | _ :: _, _, [], h, _ => by simp [assignSubFieldIds, subFieldValueOf] at h
  | (_, type) :: subFields, base, v :: values, h, admitted => by
    simp only [subFieldsAdmit, Bool.and_eq_true, Bool.or_eq_true] at admitted
    simp only [assignSubFieldIds, subFieldValueOf] at h
    split at h
    · obtain rfl := Option.some.inj h
      refine ⟨_, .head _, by assumption, ?_⟩
      cases v <;> simp_all [IcebergType.admits, Value.isNull]
    · obtain ⟨f, mem, rest⟩ := subFieldValueOf_field h admitted.2
      exact ⟨f, .tail _ mem, rest⟩

theorem subFieldValueOf_null {id : FieldId} {w : Value} : ∀ {fields : List Field},
    subFieldValueOf id fields (fields.map fun _ => .null) = some w → w = .null ∧ ∃ f ∈ fields, f.id = id
  | [], h => by simp [subFieldValueOf] at h
  | field :: fields, h => by
    simp only [List.map_cons, subFieldValueOf] at h
    split at h
    · exact ⟨(Option.some.inj h).symm, field, .head _, by assumption⟩
    · obtain ⟨null, f, mem, same⟩ := subFieldValueOf_null h
      exact ⟨null, f, .tail _ mem, same⟩

theorem subFieldValueOf_isSome {id : FieldId} : ∀ {fields : List Field} {values : List Value},
    fields.length = values.length → (∃ f ∈ fields, f.id = id) → (subFieldValueOf id fields values).isSome
  | [], _, _, ⟨_, h, _⟩ => by cases h
  | _ :: _, [], length, _ => by simp at length
  | field :: fields, v :: values, length, ⟨f, mem, same⟩ => by
    simp only [subFieldValueOf]
    split
    · rfl
    · rename_i other
      rcases List.mem_cons.mp mem with rfl | mem
      · exact absurd same other
      · exact subFieldValueOf_isSome (by simpa using length) ⟨f, mem, same⟩

theorem subFieldsAdmit_length {subFields : List (String × PrimitiveType)} {base : FieldId} : ∀ {values : List Value},
    subFieldsAdmit subFields values → (assignSubFieldIds base subFields).length = values.length := by
  induction subFields generalizing base with
  | nil => intro values h; cases values <;> simp_all [subFieldsAdmit, assignSubFieldIds]
  | cons _ _ ih =>
    intro values h
    cases values with
    | nil => simp [subFieldsAdmit] at h
    | cons _ values =>
      simp only [subFieldsAdmit, Bool.and_eq_true] at h
      simp [assignSubFieldIds, ih h.2]

theorem subField_primitive {field : Field} : ∀ {subFields : List (String × PrimitiveType)} {base : FieldId},
    field ∈ assignSubFieldIds base subFields → ∃ type, field.type = .primitive type
  | (_, type) :: subFields, _, mem => by
    simp only [assignSubFieldIds, List.mem_cons] at mem
    rcases mem with rfl | mem
    · exact ⟨type, rfl⟩
    · exact subField_primitive mem

/-- Sub-fields are identified by their offsets, starting at `1`. -/
theorem subField_offset {id : FieldId} : ∀ {subFields : List (String × PrimitiveType)} {base : FieldId},
    (∃ field ∈ assignSubFieldIds base subFields, field.id = id) ↔ ∃ i < subFields.length, id = base + (i + 1)
  | [], _ => by simp [assignSubFieldIds]
  | (_, type) :: subFields, base => by
    simp only [assignSubFieldIds, List.mem_cons, exists_eq_or_imp, subField_offset, List.length_cons]
    constructor
    · rintro (rfl | ⟨i, hi, rfl⟩)
      · exact ⟨0, by omega, rfl⟩
      · exact ⟨i + 1, by omega, Nat.add_right_comm base 1 (i + 1)⟩
    · rintro ⟨i, hi, rfl⟩
      cases i with
      | zero => exact .inl rfl
      | succ i => exact .inr ⟨i, by omega, (Nat.add_right_comm base 1 (i + 1)).symm⟩

theorem file_nestedFields {fieldId : FieldId} {singleValued nullable : Bool} {f : NestedField} :
    f ∈ IcebergType.file.nestedFields fieldId singleValued nullable ↔
      ∃ field ∈ fileFields fieldId, f = ⟨field, singleValued, true⟩ := by
  simp [IcebergType.nestedFields, eq_comm]

/-! ### Nested fields -/

mutual

/-- A value that is found belongs to the type of its field. -/
theorem valueOf_field (id : FieldId) (w : Value) (nullable : Bool) : ∀ (fieldId : FieldId) (type : IcebergType)
    (v : Value), type.valueOf id fieldId v = some w → type.admits false v →
      ∃ f ∈ type.nestedFields fieldId true nullable, f.singleValued ∧ f.field.id = id ∧ f.field.type.admits false w
  | fieldId, .file, v, h, admitted => by
    cases v <;> simp only [IcebergType.valueOf, reduceCtorEq] at h
    · obtain ⟨rfl, f, mem, same⟩ := subFieldValueOf_null h
      exact ⟨_, file_nestedFields.mpr ⟨f, mem, rfl⟩, rfl, same, by rw [admits_null]; rfl⟩
    · obtain ⟨f, mem, same, admitted⟩ := subFieldValueOf_field h admitted
      exact ⟨_, file_nestedFields.mpr ⟨f, mem, rfl⟩, rfl, same, admitted⟩
  | _, .struct fields, v, h, admitted => by
    cases v <;> simp only [IcebergType.valueOf, reduceCtorEq] at h
    · exact fieldValueOf_field id w nullable fields _ h (nullableFields_null fields)
    · exact fieldValueOf_field id w nullable fields _ h (nullableFields_of_admit admitted)
  | _, .primitive _, _, h, _ | _, .variant, _, h, _ | _, .list .., _, h, _ | _, .map .., _, h, _ => by
    simp [IcebergType.valueOf] at h

theorem fieldValueOf_field (id : FieldId) (w : Value) (nullable : Bool) : ∀ (fields : List Field) (values : List Value),
    fieldValueOf id fields values = some w → NullableFields fields values →
      ∃ f ∈ structFields true nullable fields, f.singleValued ∧ f.field.id = id ∧ f.field.type.admits false w
  | [], _, h, _ => by simp [fieldValueOf] at h
  | _ :: _, [], h, _ => by simp [fieldValueOf] at h
  | ⟨fieldId, name, required, type⟩ :: fields, v :: values, h, ⟨hv, hvs⟩ => by
    simp only [fieldValueOf] at h
    simp only [structFields, List.cons_append, List.mem_cons, List.mem_append]
    split at h
    · obtain rfl := Option.some.inj h
      exact ⟨_, .inl rfl, rfl, by assumption, hv⟩
    · cases nested : type.valueOf id fieldId v with
      | some x =>
        rw [nested, Option.some_or] at h
        obtain rfl := Option.some.inj h
        obtain ⟨f, mem, rest⟩ := valueOf_field id x (nullable || !required) fieldId type v nested hv
        exact ⟨f, .inr (.inl mem), rest⟩
      | none =>
        rw [nested, Option.none_or] at h
        obtain ⟨f, mem, rest⟩ := fieldValueOf_field id w nullable fields values h hvs
        exact ⟨f, .inr (.inr mem), rest⟩

end

mutual

theorem nested_not_singleValued (nullable : Bool) : ∀ (fieldId : FieldId) (type : IcebergType),
    ∀ f ∈ type.nestedFields fieldId false nullable, f.singleValued = false
  | _, .primitive _, _, h | _, .variant, _, h => by simp [IcebergType.nestedFields] at h
  | _, .file, _, h => by obtain ⟨_, _, rfl⟩ := file_nestedFields.mp h; rfl
  | _, .struct fields, f, h => structFields_not_singleValued nullable fields f h
  | _, .list id _ element, f, h => by
    simp only [IcebergType.nestedFields, List.mem_cons] at h
    rcases h with rfl | h
    · rfl
    · exact nested_not_singleValued _ id element f h
  | _, .map keyId key valueId _ value, f, h => by
    simp only [IcebergType.nestedFields, List.cons_append, List.mem_cons, List.mem_append] at h
    rcases h with rfl | h | rfl | h
    · rfl
    · exact nested_not_singleValued _ keyId key f h
    · rfl
    · exact nested_not_singleValued _ valueId value f h

theorem structFields_not_singleValued (nullable : Bool) : ∀ (fields : List Field),
    ∀ f ∈ structFields false nullable fields, f.singleValued = false
  | [], _, h => by simp [structFields] at h
  | ⟨id, _, _, type⟩ :: fields, f, h => by
    simp only [structFields, List.cons_append, List.mem_cons, List.mem_append] at h
    rcases h with rfl | h | h
    · rfl
    · exact nested_not_singleValued _ id type f h
    · exact structFields_not_singleValued _ fields f h

end

/-- Fields that are nested in a list or map do not have one value. -/
theorem list_map_not_singleValued {type : IcebergType} (not_struct : ∀ fields, type ≠ .struct fields)
    (not_file : type ≠ .file) (fieldId : FieldId) (nullable : Bool) :
    ∀ f ∈ type.nestedFields fieldId true nullable, f.singleValued = false := by
  intro f h
  cases type with
  | struct fields => exact absurd rfl (not_struct fields)
  | file => exact absurd rfl not_file
  | primitive | variant => simp [IcebergType.nestedFields] at h
  | list => exact nested_not_singleValued nullable fieldId (.list ..) f h
  | map => exact nested_not_singleValued nullable fieldId (.map ..) f h

mutual

/-- A field that is not nested in a list or map has a value. -/
theorem valueOf_isSome (id : FieldId) (nullable : Bool) : ∀ (fieldId : FieldId) (type : IcebergType) (v : Value),
    (∃ f ∈ type.nestedFields fieldId true nullable, f.singleValued ∧ f.field.id = id) → type.admits false v →
      (type.valueOf id fieldId v).isSome
  | fieldId, .file, v, ⟨_, h, _, same⟩, admitted => by
    obtain ⟨field, mem, rfl⟩ := file_nestedFields.mp h
    cases v <;> simp only [IcebergType.admits, Bool.false_eq_true] at admitted
    · exact subFieldValueOf_isSome (by simp) ⟨field, mem, same⟩
    · exact subFieldValueOf_isSome (subFieldsAdmit_length admitted) ⟨field, mem, same⟩
  | _, .struct fields, v, h, admitted => by
    cases v <;> simp only [IcebergType.admits, Bool.false_eq_true] at admitted
    · exact fieldValueOf_isSome id nullable fields _ h (nullableFields_null fields)
    · exact fieldValueOf_isSome id nullable fields _ h (nullableFields_of_admit admitted)
  | fieldId, .primitive _, _, ⟨f, h, single, _⟩, _ | fieldId, .variant, _, ⟨f, h, single, _⟩, _
  | fieldId, .list .., _, ⟨f, h, single, _⟩, _ | fieldId, .map .., _, ⟨f, h, single, _⟩, _ => by
    rw [list_map_not_singleValued (by simp) (by simp) fieldId nullable f h] at single; cases single

theorem fieldValueOf_isSome (id : FieldId) (nullable : Bool) : ∀ (fields : List Field) (values : List Value),
    (∃ f ∈ structFields true nullable fields, f.singleValued ∧ f.field.id = id) → NullableFields fields values →
      (fieldValueOf id fields values).isSome
  | [], _, ⟨_, h, _⟩, _ => by simp [structFields] at h
  | ⟨_, _, _, _⟩ :: _, [], _, h => h.elim
  | ⟨fieldId, _, required, type⟩ :: fields, v :: values, ⟨f, h, single, hid⟩, ⟨hv, hvs⟩ => by
    simp only [fieldValueOf]
    split
    · rfl
    · rename_i other
      simp only [structFields, List.cons_append, List.mem_cons, List.mem_append] at h
      rw [Option.isSome_or, Bool.or_eq_true]
      rcases h with rfl | h | h
      · exact absurd hid other
      · exact .inl (valueOf_isSome id _ fieldId type v ⟨f, h, single, hid⟩ hv)
      · exact .inr (fieldValueOf_isSome id _ fields values ⟨f, h, single, hid⟩ hvs)

end

theorem singleValuedField_some {schema : Schema} {id : FieldId} {field : Field}
    (h : schema.singleValuedField? id = some field) :
    ∃ f ∈ schema.allFields, f.singleValued ∧ f.field.id = id ∧ f.field = field := by
  simp only [Schema.singleValuedField?, Option.map_eq_some_iff] at h
  obtain ⟨f, find, same⟩ := h
  have found := List.find?_some find
  simp only [Bool.and_eq_true, beq_iff_eq] at found
  exact ⟨f, List.mem_of_find?_eq_some find, found.1, found.2, same⟩

variable {Expr : Type} [ExpressionLanguage Expr]

/-! ### An ID always identifies one field -/

omit [ExpressionLanguage Expr] in
theorem statsField_of_mem {metadata : IndexMetadata Expr} (unique : (metadata.statsFields.map (·.fieldId)).Nodup)
    {field : StatsField Expr} (mem : field ∈ metadata.statsFields) :
    metadata.statsField? field.fieldId = some field :=
  find_of_nodup unique mem

/-- The ID of a stored field is not the ID of a stats-only field. -/
theorem stored_field_not_stats_only {metadata : IndexMetadata Expr} (wf : metadata.WellFormed) {schema : Schema}
    (hs : schema ∈ metadata.schemas) {id : FieldId} {field : Field}
    (stored : schema.singleValuedField? id = some field) : metadata.statsField? id = none := by
  obtain ⟨f, mem, _, hid, _⟩ := singleValuedField_some stored
  refine List.find?_eq_none.mpr fun stats_field hf same => ?_
  have same : stats_field.fieldId = id := by simpa using same
  exact wf.stats_field_ids_not_in_schemas stats_field hf schema hs (same ▸ hid ▸ List.mem_map_of_mem mem)

/-- A stored field that is not nested in a list or map has a value for every index entry. -/
theorem stored_field_has_value {metadata : IndexMetadata Expr} (wf : metadata.WellFormed) {schema : Schema}
    (hs : schema ∈ metadata.schemas) {id : FieldId} {field : Field} (stored : schema.singleValuedField? id = some field)
    (reader : Context Expr) {entry : IndexEntry} (conform : fieldsAdmit schema.fields entry) :
    (fieldValue? reader metadata schema entry id).isSome := by
  obtain ⟨f, mem, single, hid, _⟩ := singleValuedField_some stored
  simp only [fieldValue?, stored_field_not_stats_only wf hs stored]
  exact fieldValueOf_isSome id false schema.fields entry ⟨f, mem, single, hid⟩ (nullableFields_of_admit conform)

/-! ## Ordering keys -/

/-- Every value of a field belongs to its type. -/
theorem fieldValue_type [LawfulExpressionLanguage Expr] {context : Context Expr} {metadata : IndexMetadata Expr}
    (wf : metadata.WellFormed) {schema : Schema} (hs : schema ∈ metadata.schemas) {entry : IndexEntry}
    (conform : fieldsAdmit schema.fields entry) {id : FieldId} {type : IcebergType}
    (ht : metadata.fieldType? schema id = some type) {v : Value}
    (hv : fieldValue? context metadata schema entry id = some v) : type.admits false v := by
  unfold fieldValue? at hv
  unfold IndexMetadata.fieldType? at ht
  cases stats : metadata.statsField? id with
  | some field =>
    rw [stats] at hv ht
    exact LawfulExpressionLanguage.evaluate_admits _ _ _ _ _ _ ht hv
  | none =>
    rw [stats] at hv ht
    obtain ⟨_, stored, ht⟩ := Option.map_eq_some_iff.mp ht
    obtain ⟨found, mem, _, hid, rfl⟩ := singleValuedField_some stored
    obtain ⟨f, mem', _, hid', admits⟩ :=
      fieldValueOf_field id v false schema.fields entry hv (nullableFields_of_admit conform)
    have same := eq_of_nodup_map (wf.schemas_well_formed schema hs).field_ids_unique mem' mem (hid'.trans hid.symm)
    rw [← ht, ← same]
    exact admits

/-- Every value of an ordering key belongs to a type that has an order. -/
theorem fieldValue_admits [LawfulExpressionLanguage Expr] {context : Context Expr} {metadata : IndexMetadata Expr}
    (wf : metadata.WellFormed) {schema : Schema} (hs : schema ∈ metadata.schemas) {entry : IndexEntry}
    (conform : fieldsAdmit schema.fields entry) {id : FieldId} (hi : id ∈ metadata.orderingKey) {v : Value}
    (hv : fieldValue? context metadata schema entry id = some v) :
    ∃ type, metadata.fieldType? schema id = some (.primitive type) ∧ type.isOrdered ∧
      (IcebergType.primitive type).admits false v :=
  have ⟨type, ht, ordered⟩ := wf.ordering_key_primitive id hi schema hs
  ⟨type, ht, ordered, fieldValue_type wf hs conform ht hv⟩

/-- Every value of an ordering key is equal to itself, because its type has an order. -/
theorem fieldValue_self [LawfulExpressionLanguage Expr] {context : Context Expr} {metadata : IndexMetadata Expr}
    (wf : metadata.WellFormed) {schema : Schema} (hs : schema ∈ metadata.schemas) {entry : IndexEntry}
    (conform : fieldsAdmit schema.fields entry) {id : FieldId} (hi : id ∈ metadata.orderingKey) {v : Value}
    (hv : fieldValue? context metadata schema entry id = some v) : v.order? v = some .eq :=
  have ⟨type, _, ordered, admits⟩ := fieldValue_admits wf hs conform hi hv
  order_self type ordered v admits

theorem compareKeys_self_of_values : ∀ {key : OrderingKey}, (∀ v ∈ key, v.order? v = some .eq) →
    compareKeys key key = some .eq
  | [], _ => rfl
  | v :: vs, h => by
    simp only [compareKeys, h v (.head _)]
    exact compareKeys_self_of_values fun w hw => h w (.tail _ hw)

/-- The ordering key of an index entry is equal to itself. -/
theorem orderingKey_self [LawfulExpressionLanguage Expr] {context : Context Expr} {metadata : IndexMetadata Expr}
    (wf : metadata.WellFormed) {schema : Schema} (hs : schema ∈ metadata.schemas) {entry : IndexEntry}
    (conform : fieldsAdmit schema.fields entry) {key : OrderingKey}
    (hk : orderingKey? context metadata schema entry = some key) : compareKeys key key = some .eq :=
  compareKeys_self_of_values fun _ hv =>
    have ⟨_, hi, value⟩ := mem_of_mapM_right hk hv
    fieldValue_self wf hs conform hi value

/-- Every reader and writer computes the same value, because the expressions of stats-only fields are pure. -/
theorem fieldValue_same_in_every_context {metadata : IndexMetadata Expr} (wf : metadata.WellFormed)
    (reader writer : Context Expr) (schema : Schema) (entry : IndexEntry) :
    fieldValue? reader metadata schema entry = fieldValue? writer metadata schema entry := by
  funext id
  unfold fieldValue?
  cases stats : metadata.statsField? id with
  | some field => exact wf.stats_expr_pure field (List.mem_of_find?_eq_some stats) _ _ _ _ _ fun _ _ => rfl
  | none => rfl

theorem orderingKey_same_in_every_context {metadata : IndexMetadata Expr} (wf : metadata.WellFormed)
    (reader writer : Context Expr) (schema : Schema) (entry : IndexEntry) :
    orderingKey? reader metadata schema entry = orderingKey? writer metadata schema entry := by
  rw [orderingKey?, orderingKey?, fieldValue_same_in_every_context wf reader writer]

/-! ## Reading an extract -/

theorem readRegion_some {context : Context Expr} {metadata : IndexMetadata Expr} {files : Files Expr} {schema : Schema}
    {tracked : TrackingFileEntry} {region : Region}
    (h : readRegion context metadata files schema tracked = some region) :
    files.region? (metadata.regionLocation tracked) = some region.file ∧ region.tracked = tracked ∧
      region.file.entries.mapM (promoteFields region.file.schema.fields schema.fields) = some region.entries ∧
      region.entries.mapM (orderingKey? context metadata schema) = some region.keys := by
  simp only [readRegion, Option.bind_eq_bind, Option.bind_eq_some_iff, Option.pure_def, Option.some.injEq] at h
  obtain ⟨_, file, _, entries, _, keys, rfl⟩ := h
  exact ⟨file, rfl, entries, keys⟩

theorem readExtract_some {context : Context Expr} {metadata : IndexMetadata Expr} {files : Files Expr}
    {extract : Extract} {data : ExtractData} (h : readExtract context metadata files extract = some data) :
    metadata.schema? extract.extractSchemaId = some data.schema ∧
      files.tracking? (metadata.trackingLocation extract) = some data.tracking ∧
      data.tracking.entries.mapM (readRegion context metadata files data.schema) = some data.regions := by
  simp only [readExtract, Option.bind_eq_bind, Option.bind_eq_some_iff, Option.pure_def, Option.some.injEq] at h
  obtain ⟨_, schema, _, tracking, _, regions, rfl⟩ := h
  exact ⟨schema, tracking, regions⟩

/-- The schema of an extract is in the index metadata, and the keys of a region file are those of its entries. -/
theorem read_schema_and_keys {context : Context Expr} {metadata : IndexMetadata Expr} {files : Files Expr}
    {extract : Extract} {data : ExtractData} (read : readExtract context metadata files extract = some data) :
    data.schema ∈ metadata.schemas ∧ ∀ region ∈ data.regions,
      region.entries.mapM (orderingKey? context metadata data.schema) = some region.keys := by
  obtain ⟨schema, _, regions⟩ := readExtract_some read
  refine ⟨List.mem_of_find?_eq_some schema, fun region mem => ?_⟩
  obtain ⟨_, _, h⟩ := mem_of_mapM_right regions mem
  exact (readRegion_some h).2.2.2

end Iceberg.Index
