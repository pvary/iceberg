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

/-!
# Proofs: Source Fields

* Every live row has an index entry that conforms to the extract schema: `row_has_entry`.
* The index stores the values of source fields as is, except that structs have only their mapped fields: `stored_same`.
  A null struct is stored as null: `null_found_as_null`.
* A reader finds the value of every source field by ID, including fields nested in a struct and the sub-fields of a
  `file`: `source_field_found_by_id`.
* The order of `identity-fields` has no meaning: `matchesSource_perm`, `indexEntry_perm`.
* The same holds for fields nested in a list or map, which can have several values: `nested_values_found_by_id`.
-/

open Iceberg.ExpressionLanguage (Context)

namespace Iceberg.Index

/-! ## Values of source rows -/

theorem admits_required {type : IcebergType} {v : Value} (h : type.admits false v) (not_null : v.isNull = false)
    (required : Bool) : type.admits required v := by
  cases type <;> cases v <;> simp_all [IcebergType.admits, Value.isNull]

theorem admits_weaker {type : IcebergType} {required required' : Bool} {v : Value} (h : type.admits required v)
    (weaker : required = false → required' = false) : type.admits required' v := by
  cases required with
  | false => exact weaker rfl ▸ h
  | true =>
    cases required' with
    | true => exact h
    | false => exact admits_optional h

theorem metadataColumn_reserved : ∀ column ∈ metadataColumns, maxFieldId < column.id := by decide

/-- What a source row has for a field: a value of its type, and matching values for its nested fields. -/
def HasField (row : Row) (field : Field) (required : Bool) : Prop :=
  field.type.admits required (row field.id) ∧ row.ConformsNested field.id field.type (row field.id)

theorem conforms_field {row : Row} : ∀ {fields : List Field}, row.ConformsFields fields → ∀ field ∈ fields,
    HasField row field field.required
  | ⟨_, _, _, _⟩ :: _, h, field, mem => by
    simp only [Row.ConformsFields] at h
    rcases List.mem_cons.mp mem with rfl | mem
    · exact ⟨h.1, h.2.1⟩
    · exact conforms_field h.2.2 field mem

theorem null_field {row : Row} : ∀ {fields : List Field}, row.NullFields fields → ∀ field ∈ fields,
    row field.id = .null ∧ row.ConformsNested field.id field.type .null
  | ⟨_, _, _, _⟩ :: _, h, field, mem => by
    simp only [Row.NullFields] at h
    rcases List.mem_cons.mp mem with rfl | mem
    · exact ⟨h.1, h.2.1⟩
    · exact null_field h.2.2 field mem

theorem subFields_admit {value : Field → Value} : ∀ {subFields : List (String × PrimitiveType)} {base : FieldId},
    subFieldsAdmit subFields ((assignSubFieldIds base subFields).map value) →
      ∀ field ∈ assignSubFieldIds base subFields, field.type.admits false (value field)
  | (_, type) :: subFields, base, h, field, mem => by
    simp only [assignSubFieldIds, List.map_cons, subFieldsAdmit, Bool.and_eq_true, Bool.or_eq_true] at h
    simp only [assignSubFieldIds, List.mem_cons] at mem
    rcases mem with rfl | mem
    · revert h
      cases value _ <;> simp_all [IcebergType.admits, Value.isNull]
    · exact subFields_admit h.2 field mem

mutual

/-- A row has a value for every field that is not nested in a list or map. -/
theorem nested_has_field {row : Row} (nullable : Bool) : ∀ (fieldId : FieldId) (type : IcebergType) (v : Value),
    type.admits (!nullable) v → row.ConformsNested fieldId type v →
      ∀ f ∈ type.nestedFields fieldId true nullable, f.singleValued → HasField row f.field (!f.nullable)
  | fieldId, .file, v, admitted, h => by
    intro f mem _
    obtain ⟨field, sub_field, rfl⟩ := file_nestedFields.mp mem
    obtain ⟨type, primitive⟩ := subField_primitive sub_field
    refine ⟨?_, by simp [primitive, Row.ConformsNested]⟩
    cases v <;> simp only [IcebergType.admits, Bool.false_eq_true, Row.ConformsNested] at admitted h
    · rw [h field sub_field, admits_null]; rfl
    · subst h; exact subFields_admit admitted field sub_field
  | _, .struct fields, v, admitted, h => by
    cases v <;> simp only [IcebergType.admits, Bool.false_eq_true, Bool.not_not] at admitted
    · subst admitted
      simp only [Row.ConformsNested] at h
      exact null_has_field fields h
    · simp only [Row.ConformsNested] at h
      exact fields_have_field nullable fields h.2
  | fieldId, .primitive _, _, _, _ | fieldId, .variant, _, _, _ | fieldId, .list .., _, _, _
  | fieldId, .map .., _, _, _ => by
    intro f mem single
    rw [list_map_not_singleValued (by simp) (by simp) fieldId nullable f mem] at single; cases single

theorem fields_have_field {row : Row} (nullable : Bool) : ∀ (fields : List Field), row.ConformsFields fields →
    ∀ f ∈ structFields true nullable fields, f.singleValued → HasField row f.field (!f.nullable)
  | [], _, _, mem, _ => by simp [structFields] at mem
  | ⟨id, _, required, type⟩ :: fields, h, f, mem, single => by
    simp only [Row.ConformsFields] at h
    have admitted : type.admits (!(nullable || !required)) (row id) :=
      admits_weaker h.1 fun optional => by simp [optional]
    simp only [structFields, List.cons_append, List.mem_cons, List.mem_append] at mem
    rcases mem with rfl | mem | mem
    · exact ⟨admitted, h.2.1⟩
    · exact nested_has_field _ id type (row id) admitted h.2.1 f mem single
    · exact fields_have_field nullable fields h.2.2 f mem single

theorem null_has_field {row : Row} : ∀ (fields : List Field), row.NullFields fields →
    ∀ f ∈ structFields true true fields, f.singleValued → HasField row f.field (!f.nullable)
  | [], _, _, mem, _ => by simp [structFields] at mem
  | ⟨id, _, _, type⟩ :: fields, h, f, mem, single => by
    simp only [Row.NullFields] at h
    simp only [structFields, List.cons_append, List.mem_cons, List.mem_append, Bool.true_or] at mem
    rcases mem with rfl | mem | mem
    · exact ⟨by simp only [h.1, admits_null]; rfl, by simp only [h.1]; exact h.2.1⟩
    · exact nested_has_field true id type .null (by rw [admits_null]; rfl) h.2.1 f mem single
    · exact null_has_field fields h.2.2 f mem single

end

/-! ## Finding source fields in `identity-fields` -/

theorem isMapped_iff {identityFields : List IdentityField} {sourceId columnId : FieldId} :
    isMapped identityFields sourceId columnId ↔ { sourceId, fieldId := columnId } ∈ identityFields := by
  simp [isMapped]

/-- A column is mapped from one source field only. -/
theorem identity_of_mapped {identityFields : List IdentityField} (unique : (identityFields.map (·.fieldId)).Nodup)
    {sourceId columnId : FieldId} (mapped : isMapped identityFields sourceId columnId) :
    identityFields.find? (·.fieldId == columnId) = some { sourceId, fieldId := columnId } :=
  find_of_nodup unique (isMapped_iff.mp mapped)

theorem child_mapped {identityFields : List IdentityField} {fields : List Field} {columnId : FieldId} {field : Field}
    (h : sourceChild? identityFields fields columnId = some field) :
    field ∈ fields ∧ isMapped identityFields field.id columnId :=
  ⟨List.mem_of_find?_eq_some h, List.find?_some (p := fun f : Field => isMapped identityFields f.id columnId) h⟩

theorem sourceField_mapped {identityFields : List IdentityField} {source : Schema} {columnId : FieldId}
    {nested : NestedField} (h : sourceField? identityFields source columnId = some nested) :
    nested ∈ source.allFields ∧ nested.singleValued ∧ isMapped identityFields nested.field.id columnId := by
  have found := List.find?_some h
  simp only [Bool.and_eq_true] at found
  exact ⟨List.mem_of_find?_eq_some h, found.1, found.2⟩

theorem zip_find {p : Field → Bool} : ∀ {fields : List Field} {values : List Value} {field : Field},
    fields.find? p = some field → fieldsAdmit fields values →
      ∃ v, (fields.zip values).find? (fun child => p child.1) = some (field, v) ∧
        field.type.admits field.required v
  | ⟨_, _, _, _⟩ :: _, [], _, _, admitted => by simp [fieldsAdmit] at admitted
  | ⟨id, name, required, type⟩ :: fields, v :: values, field, found, admitted => by
    simp only [fieldsAdmit, Bool.and_eq_true] at admitted
    rw [List.find?_cons] at found
    simp only [List.zip_cons_cons, List.find?_cons]
    split at found
    · obtain rfl := Option.some.inj found
      exact ⟨v, by simp, admitted.1⟩
    · exact zip_find found admitted.2

theorem zip_find_field {p : Field → Bool} : ∀ {fields : List Field} {values : List Value} {child : Field × Value},
    (fields.zip values).find? (fun child => p child.1) = some child → fields.find? p = some child.1
  | [], _, _, found => by simp at found
  | _ :: _, [], _, found => by simp at found
  | field :: fields, v :: values, child, found => by
    simp only [List.zip_cons_cons, List.find?_cons] at found ⊢
    split at found
    · obtain rfl := Option.some.inj found; rfl
    · exact zip_find_field found

theorem mem_withSubFields {identityFields : List IdentityField} {schema : Schema} {identity : IdentityField}
    (mem : identity ∈ identityFields) : identity ∈ withSubFields identityFields schema := by
  refine List.mem_flatMap.mpr ⟨identity, mem, ?_⟩
  split <;> simp

theorem withSubFields_perm {ids ids' : List IdentityField} (perm : ids'.Perm ids) (schema : Schema) :
    (withSubFields ids' schema).Perm (withSubFields ids schema) := perm.flatMap_right _

/-! ## Storing source values -/

theorem children_stored {identityFields : List IdentityField} {children : List (Field × Value)} :
    ∀ {columns : List Field},
      (∀ column ∈ columns, ∃ child v,
        children.find? (fun child => isMapped identityFields child.1.id column.id) = some child ∧
          storedValue? identityFields column.type child.1.type child.2 = some v ∧
            column.type.admits column.required v) →
        ∃ values, storedFields? identityFields columns children = some values ∧ fieldsAdmit columns values
  | [], _ => ⟨[], rfl, rfl⟩
  | ⟨_, _, _, _⟩ :: _, stores => by
    obtain ⟨child, v, found, stored, admitted⟩ := stores _ (.head _)
    obtain ⟨values, stored', admitted'⟩ := children_stored fun column mem => stores column (.tail _ mem)
    exact ⟨v :: values, by simp [storedFields?, found, stored, stored'], by simp [fieldsAdmit, admitted, admitted']⟩

mutual

/-- A column can store every value of its source field. -/
theorem value_stored {identityFields : List IdentityField} : ∀ (id sourceId : FieldId) (column source : IcebergType)
    (v : Value) (required : Bool), StoresType identityFields id sourceId column source → source.admits required v →
      ∃ stored, storedValue? identityFields column source v = some stored ∧ column.admits required stored
  | _, _, .primitive _, source, v, required, stores, admitted => by
    cases source <;> simp only [StoresType] at stores
    subst stores
    exact ⟨v, by simp [storedValue?], admitted⟩
  | _, _, .variant, source, v, required, stores, admitted | _, _, .file, source, v, required, stores, admitted => by
    cases source <;> simp only [StoresType] at stores
    exact ⟨v, by simp [storedValue?], admitted⟩
  | _, _, .struct columns, source, v, required, stores, admitted => by
    cases source <;> simp only [StoresType] at stores
    cases v <;> simp only [IcebergType.admits, Bool.false_eq_true] at admitted
    · exact ⟨.null, by simp [storedValue?], by rw [admits_null]; exact admitted⟩
    · obtain ⟨values, stored, admitted'⟩ := children_stored (columns_store columns _ _ stores admitted)
      exact ⟨.struct values, by simp [storedValue?, stored], admitted'⟩
  | _, _, .list _ elementRequired column, source, v, required, stores, admitted => by
    cases source <;> simp only [StoresType] at stores
    cases v <;> simp only [IcebergType.admits, Bool.false_eq_true, List.all_eq_true] at admitted
    · exact ⟨.null, by simp [storedValue?], by rw [admits_null]; exact admitted⟩
    · obtain ⟨elements, stored, _, admitted'⟩ := mapM_readable fun v mem =>
        have ⟨v', stored, admitted'⟩ := value_stored _ _ column _ v _ stores.2.2 (admitted v mem)
        ⟨v', stored, admits_weaker admitted' stores.2.1⟩
      exact ⟨.list elements, by simp [storedValue?, stored], admitted'⟩
  | _, _, .map _ key _ valueRequired value, source, v, required, stores, admitted => by
    cases source <;> simp only [StoresType] at stores
    cases v <;> simp only [IcebergType.admits, Bool.false_eq_true, Bool.and_eq_true, List.all_eq_true,
      beq_iff_eq] at admitted
    · exact ⟨.null, by simp [storedValue?], by rw [admits_null]; exact admitted⟩
    · obtain ⟨⟨same_length, keys_admitted⟩, values_admitted⟩ := admitted
      obtain ⟨_, stores_key, _, optional, stores_value⟩ := stores
      obtain ⟨keys, stored, length, admitted⟩ := mapM_readable fun v mem =>
        value_stored _ _ key _ v true stores_key (keys_admitted v mem)
      obtain ⟨values, stored', length', admitted'⟩ := mapM_readable fun v mem =>
        have ⟨v', stored, admitted'⟩ := value_stored _ _ value _ v _ stores_value (values_admitted v mem)
        ⟨v', stored, admits_weaker admitted' optional⟩
      refine ⟨.map keys values, by simp [storedValue?, stored, stored'], ?_⟩
      simp only [IcebergType.admits, Bool.and_eq_true, beq_iff_eq]
      exact ⟨⟨by omega, admitted⟩, admitted'⟩

theorem columns_store {identityFields : List IdentityField} : ∀ (columns fields : List Field) (values : List Value),
    StoresFields identityFields columns fields → fieldsAdmit fields values → ∀ column ∈ columns, ∃ child v,
      (fields.zip values).find? (fun child => isMapped identityFields child.1.id column.id) = some child ∧
        storedValue? identityFields column.type child.1.type child.2 = some v ∧ column.type.admits column.required v
  | ⟨_, _, _, type⟩ :: columns, fields, values, stores, admitted, column, mem => by
    simp only [StoresFields] at stores
    rcases List.mem_cons.mp mem with rfl | mem
    · obtain ⟨field, found, optional, stores_type⟩ := stores.1
      obtain ⟨v, found, field_admitted⟩ := zip_find found admitted
      obtain ⟨v', stored, admitted'⟩ := value_stored _ _ type field.type v field.required stores_type field_admitted
      exact ⟨_, v', found, stored, admits_weaker admitted' optional⟩
    · exact columns_store columns fields values stores.2 admitted column mem

end

theorem fieldsAdmit_of_columns {value : Field → Option Value} : ∀ {columns : List Field} {values : List Value},
    columns.mapM value = some values →
      (∀ column ∈ columns, ∀ v, value column = some v → column.type.admits column.required v) →
        fieldsAdmit columns values
  | [], _, h, _ => by simp at h; subst h; rfl
  | ⟨_, _, _, _⟩ :: _, _, h, admitted => by
    obtain ⟨v, vs, hv, hvs, rfl⟩ := mapM_cons_some h
    simp only [fieldsAdmit, Bool.and_eq_true]
    exact ⟨admitted _ (.head _) v hv, fieldsAdmit_of_columns hvs fun column mem => admitted column (.tail _ mem)⟩

variable {Expr : Type} [ExpressionLanguage Expr] {context : Context Expr} {metadata : IndexMetadata Expr}
  {source schema : Schema} {row : Row}

omit [ExpressionLanguage Expr] in
/-- Every live row has an index entry that conforms to the extract schema. -/
theorem row_has_entry (unique : (metadata.identityFields.map (·.fieldId)).Nodup)
    (matching : MatchesSource metadata.identityFields source schema) (conforms : row.Conforms source)
    (not_null : ∀ identity ∈ metadata.identityFields, maxFieldId < identity.sourceId →
      (row identity.sourceId).isNull = false) :
    ∃ entry, indexEntry? metadata source schema row = some entry ∧ fieldsAdmit schema.fields entry := by
  have stores (column : Field) (hc : column ∈ schema.fields) : ∃ v,
      (match sourceField? metadata.identityFields source column.id with
        | some nested => storedValue? (withSubFields metadata.identityFields schema) column.type nested.field.type
          (row nested.field.id)
        | none => (metadata.identityFields.find? (·.fieldId == column.id)).map fun identity =>
          row identity.sourceId) = some v ∧ column.type.admits column.required v := by
    have matching := matching column hc
    split at matching
    · rename_i nested found
      obtain ⟨mem, single, _⟩ := sourceField_mapped found
      have admitted := (fields_have_field false source.fields conforms.table_fields nested mem single).1
      obtain ⟨v, stored, admitted'⟩ := value_stored _ _ column.type _ _ _ matching.2 admitted
      rw [found]
      exact ⟨v, stored, admits_weaker admitted' fun h => matching.1 (by simpa using h)⟩
    · rename_i not_found
      obtain ⟨metadata_column, mem, mapped, type, required⟩ := matching
      have mem := (List.mem_filter.mp mem).1
      obtain ⟨primitive, hp, same_type⟩ := Option.map_eq_some_iff.mp type
      have admitted := conforms.metadata_columns metadata_column mem primitive hp
      rw [same_type] at admitted
      rw [not_found, identity_of_mapped unique mapped]
      exact ⟨_, rfl, admits_required admitted
        (not_null _ (isMapped_iff.mp mapped) (metadataColumn_reserved _ mem)) _⟩
  obtain ⟨entry, map, _⟩ := mapM_isSome fun column hc => by
    obtain ⟨_, h, _⟩ := stores column hc
    exact Option.isSome_iff_exists.mpr ⟨_, h⟩
  refine ⟨entry, map, fieldsAdmit_of_columns map fun column hc v hv => ?_⟩
  obtain ⟨_, hv', admitted⟩ := stores column hc
  exact Option.some.inj (hv'.symm.trans hv) ▸ admitted

/-! ## Stored values are the source values -/

mutual

/-- Whether a stored value is the source value, except that structs can have fewer fields. Lists and maps have the same
elements in the same order. -/
def SameValue : Value → Value → Prop
  | .struct _, .struct _ => True
  | .list stored, .list source => SameValues stored source
  | .map storedKeys storedValues, .map keys values => SameValues storedKeys keys ∧ SameValues storedValues values
  | stored, source => stored = source

def SameValues : List Value → List Value → Prop
  | [], [] => True
  | stored :: storedRest, source :: sourceRest => SameValue stored source ∧ SameValues storedRest sourceRest
  | _, _ => False

end

mutual

theorem sameValue_self : ∀ v, SameValue v v
  | .struct _ => by simp [SameValue]
  | .list elements => by simpa only [SameValue] using sameValues_self elements
  | .map keys values => by simpa only [SameValue] using ⟨sameValues_self keys, sameValues_self values⟩
  | .null | .boolean _ | .integral _ | .floating _ | .string _ | .bytes _ | .encoded _ => by simp [SameValue]

theorem sameValues_self : ∀ values, SameValues values values
  | [] => by simp [SameValues]
  | v :: values => by simpa only [SameValues] using ⟨sameValue_self v, sameValues_self values⟩

end

theorem sameValues_of_mapM {f : Value → Option Value} : ∀ {values stored : List Value},
    values.mapM f = some stored → (∀ v v', f v = some v' → SameValue v' v) → SameValues stored values
  | [], _, h, _ => by simp at h; subst h; simp [SameValues]
  | v :: values, _, h, same => by
    obtain ⟨_, _, hv, hvs, rfl⟩ := mapM_cons_some h
    simpa only [SameValues] using ⟨same v _ hv, sameValues_of_mapM hvs same⟩

/-- The index stores source values as is, except that structs have only their mapped fields. -/
theorem stored_same {identityFields : List IdentityField} : ∀ (column source : IcebergType) (v stored : Value),
    storedValue? identityFields column source v = some stored → SameValue stored v
  | .struct columns, source, v, stored, h => by
    cases source <;> cases v <;> simp only [storedValue?, Option.some.injEq, Option.map_eq_some_iff] at h <;>
      first
        | (subst h; exact sameValue_self _)
        | (obtain ⟨_, _, rfl⟩ := h; simp [SameValue])
  | .list _ _ column, source, v, stored, h => by
    cases source <;> cases v <;> simp only [storedValue?, Option.some.injEq, Option.map_eq_some_iff] at h <;>
      first
        | (subst h; exact sameValue_self _)
        | (obtain ⟨_, h, rfl⟩ := h
           simpa only [SameValue] using sameValues_of_mapM h fun v v' => stored_same column _ v v')
  | .map _ key _ _ value, source, v, stored, h => by
    cases source <;> cases v <;> simp only [storedValue?, Option.some.injEq, Option.bind_eq_bind,
      Option.bind_eq_some_iff, Option.pure_def] at h <;>
      first
        | (subst h; exact sameValue_self _)
        | (obtain ⟨_, hk, _, hv, rfl⟩ := h
           simpa only [SameValue] using ⟨sameValues_of_mapM hk fun v v' => stored_same key _ v v',
             sameValues_of_mapM hv fun v v' => stored_same value _ v v'⟩)
  | .primitive _, _, _, _, h | .variant, _, _, _, h | .file, _, _, _, h => by
    simp only [storedValue?, Option.some.injEq] at h
    subst h; exact sameValue_self _

/-- A null struct is stored as null, so it is not mistaken for a struct with null fields. -/
theorem null_found_as_null {stored source : Value} (same : SameValue stored source) :
    stored.isNull = source.isNull := by
  cases stored <;> cases source <;> simp_all [SameValue, Value.isNull]

/-! ## Finding source fields -/

/-- Whether a value that is found for a column is the value of its source field. -/
def FoundSource (identityFields : List IdentityField) (row : Row) (id : FieldId) (v : Value) : Prop :=
  ∃ identity, identityFields.find? (·.fieldId == id) = some identity ∧ SameValue v (row identity.sourceId)

theorem zip_map {α β : Type} (f : α → β) : ∀ l : List α, l.zip (l.map f) = l.map fun a => (a, f a)
  | [] => rfl
  | a :: l => by simp [zip_map f l]

/-- A sub-field is found at its offset. -/
theorem subField_found {id : FieldId} {w : Value} {value : FieldId → Value} :
    ∀ {subFields : List (String × PrimitiveType)} {base sourceBase : FieldId},
      subFieldValueOf id (assignSubFieldIds base subFields)
        ((assignSubFieldIds sourceBase subFields).map fun field => value field.id) = some w →
          ∃ i < subFields.length, id = base + (i + 1) ∧ w = value (sourceBase + (i + 1))
  | [], _, _, h => by simp [assignSubFieldIds, subFieldValueOf] at h
  | (_, _) :: subFields, base, sourceBase, h => by
    simp only [assignSubFieldIds, List.map_cons, subFieldValueOf] at h
    split at h
    · rename_i same
      exact ⟨0, by simp, same.symm, (Option.some.inj h).symm⟩
    · obtain ⟨i, hi, rfl, rfl⟩ := subField_found h
      refine ⟨i + 1, by simpa using hi, Nat.add_right_comm base 1 (i + 1), ?_⟩
      exact congrArg value (Nat.add_right_comm sourceBase 1 (i + 1))

mutual

theorem found_in_type {identityFields : List IdentityField} (unique : (identityFields.map (·.fieldId)).Nodup)
    {row : Row} (id : FieldId) (w : Value) : ∀ (columnId sourceId : FieldId) (column source : IcebergType)
      (v stored : Value), StoresType identityFields columnId sourceId column source →
        row.ConformsNested sourceId source v → storedValue? identityFields column source v = some stored →
          column.valueOf id columnId stored = some w → FoundSource identityFields row id w
  | columnId, sourceId, .file, source, v, stored, stores, conforms, h, found => by
    cases source <;> simp only [StoresType] at stores
    simp only [storedValue?, Option.some.injEq] at h
    subst h
    cases v <;> simp only [IcebergType.valueOf, Row.ConformsNested, reduceCtorEq] at conforms found
    · obtain ⟨rfl, field⟩ := subFieldValueOf_null found
      obtain ⟨i, hi, rfl⟩ := subField_offset.mp field
      obtain ⟨source_field, mem, same⟩ := subField_offset.mpr ⟨i, hi, rfl⟩
      refine ⟨_, identity_of_mapped unique (stores i hi), ?_⟩
      show SameValue _ (row (sourceId + (i + 1)))
      rw [← same, conforms source_field mem]
      exact sameValue_self _
    · subst conforms
      obtain ⟨i, hi, rfl, rfl⟩ := subField_found found
      exact ⟨_, identity_of_mapped unique (stores i hi), sameValue_self _⟩
  | _, _, .struct columns, source, v, stored, stores, conforms, h, found => by
    cases source <;> simp only [StoresType] at stores
    cases v with
    | struct values =>
      simp only [storedValue?, Option.map_eq_some_iff] at h
      obtain ⟨values', h, rfl⟩ := h
      simp only [Row.ConformsNested] at conforms
      simp only [IcebergType.valueOf] at found
      exact found_in_fields unique id w columns _ values' stores conforms.2 (conforms.1 ▸ h) found
    | null =>
      simp only [storedValue?, Option.some.injEq] at h
      subst h
      simp only [Row.ConformsNested] at conforms
      simp only [IcebergType.valueOf] at found
      exact found_in_null unique id w columns _ stores conforms found
    | _ =>
      simp only [storedValue?, Option.some.injEq] at h
      subst h
      simp [IcebergType.valueOf] at found
  | _, _, .primitive _, _, _, _, _, _, _, found | _, _, .variant, _, _, _, _, _, _, found
  | _, _, .list .., _, _, _, _, _, _, found | _, _, .map .., _, _, _, _, _, _, found => by
    simp [IcebergType.valueOf] at found

theorem found_in_fields {identityFields : List IdentityField} (unique : (identityFields.map (·.fieldId)).Nodup)
    {row : Row} (id : FieldId) (w : Value) : ∀ (columns fields : List Field) (values : List Value),
      StoresFields identityFields columns fields → row.ConformsFields fields →
        storedFields? identityFields columns (fields.zip (fields.map fun field => row field.id)) = some values →
          fieldValueOf id columns values = some w → FoundSource identityFields row id w
  | [], _, _, _, _, _, found => by simp [fieldValueOf] at found
  | ⟨columnId, _, _, type⟩ :: columns, fields, values, stores, conforms, h, found => by
    simp only [StoresFields] at stores
    obtain ⟨field, child, _, stores_type⟩ := stores.1
    obtain ⟨mem, mapped⟩ := child_mapped child
    simp only [storedFields?, Option.bind_eq_bind, Option.bind_eq_some_iff, Option.pure_def, Option.some.injEq] at h
    obtain ⟨pair, hp, v, stored, vs, stored', rfl⟩ := h
    obtain rfl := Option.some.inj (child.symm.trans (zip_find_field hp))
    have value : pair.2 = row pair.1.id := by
      have mem := List.mem_of_find?_eq_some hp
      rw [zip_map] at mem
      obtain ⟨_, _, rfl⟩ := List.mem_map.mp mem
      rfl
    rw [value] at stored
    simp only [fieldValueOf] at found
    split at found
    · rename_i same
      obtain rfl := Option.some.inj found
      exact ⟨_, same ▸ identity_of_mapped unique mapped, stored_same _ _ _ _ stored⟩
    · rcases Option.or_eq_some_iff.mp found with found | ⟨_, found⟩
      · exact found_in_type unique id w _ _ type _ _ v stores_type (conforms_field conforms _ mem).2 stored found
      · exact found_in_fields unique id w columns fields vs stores.2 conforms stored' found

theorem found_in_null {identityFields : List IdentityField} (unique : (identityFields.map (·.fieldId)).Nodup)
    {row : Row} (id : FieldId) (w : Value) : ∀ (columns fields : List Field),
      StoresFields identityFields columns fields → row.NullFields fields →
        fieldValueOf id columns (columns.map fun _ => .null) = some w → FoundSource identityFields row id w
  | [], _, _, _, found => by simp [fieldValueOf] at found
  | ⟨columnId, _, _, type⟩ :: columns, fields, stores, null, found => by
    simp only [StoresFields] at stores
    obtain ⟨field, child, _, stores_type⟩ := stores.1
    obtain ⟨mem, mapped⟩ := child_mapped child
    obtain ⟨field_null, nested⟩ := null_field null field mem
    simp only [List.map_cons, fieldValueOf] at found
    split at found
    · rename_i same
      obtain rfl := Option.some.inj found
      exact ⟨_, same ▸ identity_of_mapped unique mapped, by rw [field_null]; exact sameValue_self _⟩
    · rcases Option.or_eq_some_iff.mp found with found | ⟨_, found⟩
      · exact found_in_type unique id w _ _ type field.type .null .null stores_type nested
          (by cases type <;> cases field.type <;> simp [storedValue?]) found
      · exact found_in_null unique id w columns fields stores.2 null found

end

theorem found_in_entry {identityFields all : List IdentityField} (subset : ∀ identity ∈ identityFields, identity ∈ all)
    (unique_ids : (identityFields.map (·.fieldId)).Nodup) (unique : (all.map (·.fieldId)).Nodup)
    {source : Schema} {row : Row} (conforms : row.Conforms source) (id : FieldId) (w : Value)
    {value : Field → Option Value}
    (value_eq : value = fun column => match sourceField? identityFields source column.id with
      | some nested => storedValue? all column.type nested.field.type (row nested.field.id)
      | none => (identityFields.find? (·.fieldId == column.id)).map fun identity => row identity.sourceId) :
      ∀ (columns : List Field) (values : List Value),
        (∀ column ∈ columns, match sourceField? identityFields source column.id with
          | some nested => (nested.nullable → column.required = false) ∧
              StoresType all column.id nested.field.id column.type nested.field.type
          | none => StoresMetadataColumn identityFields column) →
        columns.mapM value = some values → fieldValueOf id columns values = some w → FoundSource all row id w
  | [], _, _, _, found => by simp [fieldValueOf] at found
  | ⟨columnId, name, required, type⟩ :: columns, values, matching, h, found => by
    obtain ⟨v, vs, stored, rest, rfl⟩ := mapM_cons_some h
    have matches_column := matching _ (.head _)
    have in_all {sourceId : FieldId} (mapped : isMapped identityFields sourceId columnId) :=
      identity_of_mapped unique (isMapped_iff.mpr (subset _ (isMapped_iff.mp mapped)))
    subst value_eq
    simp only [fieldValueOf] at found
    split at matches_column
    · rename_i nested source_field
      obtain ⟨mem, single, mapped⟩ := sourceField_mapped source_field
      simp only at source_field
      simp only [source_field] at stored
      split at found
      · rename_i same
        obtain rfl := Option.some.inj found
        exact ⟨_, same ▸ in_all mapped, stored_same _ _ _ _ stored⟩
      · rcases Option.or_eq_some_iff.mp found with found | ⟨_, found⟩
        · have nested_conforms := (fields_have_field false source.fields conforms.table_fields nested mem single).2
          exact found_in_type unique id w _ _ type _ _ v matches_column.2 nested_conforms stored found
        · exact found_in_entry subset unique_ids unique conforms id w rfl columns vs
            (fun column mem => matching column (.tail _ mem)) rest found
    · rename_i no_source_field
      obtain ⟨metadata_column, _, mapped, same_type, _⟩ := matches_column
      simp only at no_source_field
      simp only [no_source_field, identity_of_mapped unique_ids mapped, Option.map_some, Option.some.injEq] at stored
      split at found
      · rename_i same
        obtain rfl := Option.some.inj found
        exact ⟨_, same ▸ in_all mapped, by rw [← stored]; exact sameValue_self _⟩
      · rcases Option.or_eq_some_iff.mp found with found | ⟨_, found⟩
        · obtain ⟨_, _, rfl⟩ := Option.map_eq_some_iff.mp same_type
          simp [IcebergType.valueOf] at found
        · exact found_in_entry subset unique_ids unique conforms id w rfl columns vs
            (fun column mem => matching column (.tail _ mem)) rest found

/-- A reader finds the value of every source field by ID: `identity-fields` gives the ID of the column, and the index
entry has the value of the source field in this column. This includes fields that are nested in a struct, and the
sub-fields of a `file`, which are found by their offset. -/
theorem source_field_found_by_id (wf : metadata.WellFormed) (hs : schema ∈ metadata.schemas)
    (matching : MatchesSource metadata.identityFields source schema) (conforms : row.Conforms source)
    (not_null : ∀ identity ∈ metadata.identityFields, maxFieldId < identity.sourceId →
      (row identity.sourceId).isNull = false) :
    ∃ entry, indexEntry? metadata source schema row = some entry ∧
      ∀ identity ∈ withSubFields metadata.identityFields schema, (schema.singleValuedField? identity.fieldId).isSome →
        ∃ v, fieldValue? context metadata schema entry identity.fieldId = some v ∧
          SameValue v (row identity.sourceId) := by
  have unique_ids := wf.identity_field_ids_unique
  have unique := (wf.columns_are_identity_columns schema hs).nodup_iff.mp
    (wf.schemas_well_formed schema hs).field_ids_unique
  obtain ⟨entry, stored, conform⟩ := row_has_entry unique_ids matching conforms not_null
  refine ⟨entry, stored, fun identity hi single => ?_⟩
  obtain ⟨field, single⟩ := Option.isSome_iff_exists.mp single
  obtain ⟨v, found⟩ := Option.isSome_iff_exists.mp (stored_field_has_value wf hs single context conform)
  refine ⟨v, found, ?_⟩
  simp only [fieldValue?, stored_field_not_stats_only wf hs single] at found
  obtain ⟨other, ho, same⟩ := found_in_entry (fun _ => mem_withSubFields) unique_ids unique conforms _ v rfl
    schema.fields entry matching stored found
  obtain rfl := Option.some.inj (ho.symm.trans (find_of_nodup unique hi))
  exact same

/-! ## The order of `identity-fields` -/

mutual

theorem storedValue_congr {ids ids' : List IdentityField} (same : isMapped ids' = isMapped ids) :
    ∀ (column source : IcebergType) (v : Value), storedValue? ids' column source v = storedValue? ids column source v
  | .struct columns, source, v => by
    cases source <;> cases v <;> simp [storedValue?, storedFields_congr same columns]
  | .list _ _ column, source, v => by
    have element (source : IcebergType) : storedValue? ids' column source = storedValue? ids column source :=
      funext (storedValue_congr same column source)
    cases source <;> cases v <;> simp [storedValue?, element]
  | .map _ key _ _ value, source, v => by
    have same_key (source : IcebergType) : storedValue? ids' key source = storedValue? ids key source :=
      funext (storedValue_congr same key source)
    have same_value (source : IcebergType) : storedValue? ids' value source = storedValue? ids value source :=
      funext (storedValue_congr same value source)
    cases source <;> cases v <;> simp [storedValue?, same_key, same_value]
  | .primitive _, _, _ | .variant, _, _ | .file, _, _ => by simp [storedValue?]

theorem storedFields_congr {ids ids' : List IdentityField} (same : isMapped ids' = isMapped ids) :
    ∀ (columns : List Field) (children : List (Field × Value)),
      storedFields? ids' columns children = storedFields? ids columns children
  | [], _ => by simp [storedFields?]
  | ⟨_, _, _, type⟩ :: columns, children => by
    simp only [storedFields?, same, storedValue_congr same type, storedFields_congr same columns]

end

mutual

theorem storesType_congr {ids ids' : List IdentityField} (same : isMapped ids' = isMapped ids) :
    ∀ (id sourceId : FieldId) (column source : IcebergType),
      StoresType ids' id sourceId column source = StoresType ids id sourceId column source
  | _, _, .struct columns, source => by cases source <;> simp [StoresType, storesFields_congr same columns]
  | _, _, .list _ _ column, source => by
    cases source <;> simp [StoresType, same, storesType_congr same _ _ column]
  | _, _, .map _ key _ _ value, source => by
    cases source <;> simp [StoresType, same, storesType_congr same _ _ key, storesType_congr same _ _ value]
  | _, _, .primitive _, source | _, _, .variant, source | _, _, .file, source => by
    cases source <;> simp [StoresType, same]

theorem storesFields_congr {ids ids' : List IdentityField} (same : isMapped ids' = isMapped ids) :
    ∀ columns fields : List Field, StoresFields ids' columns fields = StoresFields ids columns fields
  | [], _ => by simp [StoresFields]
  | ⟨_, _, _, type⟩ :: columns, fields => by
    simp only [StoresFields, sourceChild?, same, storesType_congr same _ _ type, storesFields_congr same columns]

end

theorem isMapped_perm {ids ids' : List IdentityField} (perm : ids'.Perm ids) : isMapped ids' = isMapped ids := by
  funext sourceId columnId
  rw [Bool.eq_iff_iff, isMapped_iff, isMapped_iff]
  exact perm.mem_iff

/-- The order of `identity-fields` does not change which source tables an extract schema matches. -/
theorem matchesSource_perm {ids ids' : List IdentityField} (perm : ids'.Perm ids) (source schema : Schema) :
    MatchesSource ids' source schema = MatchesSource ids source schema := by
  have same := isMapped_perm perm
  have same_types := storesType_congr (isMapped_perm (withSubFields_perm perm schema))
  simp only [MatchesSource, sourceField?, StoresMetadataColumn, same, same_types]

omit [ExpressionLanguage Expr] in
/-- The order of `identity-fields` does not change index entries. -/
theorem indexEntry_perm {metadata metadata' : IndexMetadata Expr}
    (perm : metadata'.identityFields.Perm metadata.identityFields)
    (unique : (metadata.identityFields.map (·.fieldId)).Nodup) (source schema : Schema) :
    indexEntry? metadata' source schema = indexEntry? metadata source schema := by
  have same := isMapped_perm perm
  have same_values := storedValue_congr (isMapped_perm (withSubFields_perm perm schema))
  funext row
  simp only [indexEntry?, sourceField?, same, same_values, find_of_perm perm unique]

/-! ## Finding fields in lists and maps -/

/-- The values of a sub-field. -/
def subFieldValuesOf (id : FieldId) : List Field → List Value → List Value
  | field :: fields, v :: values => (if field.id = id then [v] else []) ++ subFieldValuesOf id fields values
  | _, _ => []

mutual

/-- All values of a field in a value. A field nested in a list or map has a value for every element. `fieldId` is the ID
of the field that has the type. -/
def typeValuesOf (id fieldId : FieldId) : IcebergType → Value → List Value
  | .struct fields, .struct values => fieldValuesOf id fields values
  | .file, .struct values => subFieldValuesOf id (fileFields fieldId) values
  | .list elementId _ element, .list elements => elementValuesOf id elementId element elements
  | .map keyId key valueId _ value, .map keys values =>
    elementValuesOf id keyId key keys ++ elementValuesOf id valueId value values
  | _, _ => []

/-- The values of a field in the elements of a list, or in the keys or values of a map. -/
def elementValuesOf (id elementId : FieldId) (element : IcebergType) (elements : List Value) : List Value :=
  elements.flatMap fun v => (if elementId = id then [v] else []) ++ typeValuesOf id elementId element v

def fieldValuesOf (id : FieldId) : List Field → List Value → List Value
  | ⟨fieldId, _, _, type⟩ :: fields, v :: values =>
    (if fieldId = id then [v] else []) ++ typeValuesOf id fieldId type v ++ fieldValuesOf id fields values
  | _, _ => []

end

/-- Whether a value that is found for a column is one of the values of its source field. -/
def FoundIn (identityFields : List IdentityField) (id : FieldId) (w : Value) (sourceValues : FieldId → List Value) :
    Prop :=
  ∃ sourceId, isMapped identityFields sourceId id ∧ ∃ w' ∈ sourceValues sourceId, SameValue w w'

theorem subFieldValues_found {id : FieldId} {w : Value} : ∀ {subFields : List (String × PrimitiveType)}
    {base : FieldId} (sourceBase : FieldId) {values : List Value},
      w ∈ subFieldValuesOf id (assignSubFieldIds base subFields) values →
        ∃ i < subFields.length, id = base + (i + 1) ∧
          w ∈ subFieldValuesOf (sourceBase + (i + 1)) (assignSubFieldIds sourceBase subFields) values
  | [], _, _, _, h => by simp [assignSubFieldIds, subFieldValuesOf] at h
  | _ :: _, _, _, [], h => by simp [assignSubFieldIds, subFieldValuesOf] at h
  | (_, _) :: subFields, base, sourceBase, _ :: values, h => by
    simp only [assignSubFieldIds, subFieldValuesOf, List.mem_append] at h ⊢
    rcases h with h | h
    · split at h
      · rename_i same
        exact ⟨0, by simp, same.symm, .inl (by simpa using h)⟩
      · cases h
    · obtain ⟨i, hi, rfl, mem⟩ := subFieldValues_found (sourceBase + 1) h
      refine ⟨i + 1, by simpa using hi, Nat.add_right_comm base 1 (i + 1), .inr ?_⟩
      exact (Nat.add_right_comm sourceBase 1 (i + 1) : sourceBase + 1 + (i + 1) = _) ▸ mem

theorem elements_found {identityFields : List IdentityField} {id elementId sourceId : FieldId}
    {column source : IcebergType} (mapped : isMapped identityFields sourceId elementId)
    (element_found : ∀ v v', storedValue? identityFields column source v = some v' →
      ∀ w ∈ typeValuesOf id elementId column v',
        FoundIn identityFields id w fun id => typeValuesOf id sourceId source v) {elements stored : List Value}
    (h : elements.mapM (storedValue? identityFields column source) = some stored) :
    ∀ w ∈ elementValuesOf id elementId column stored,
      FoundIn identityFields id w fun id => elementValuesOf id sourceId source elements := by
  intro w mem
  obtain ⟨v', hv', mem⟩ := List.mem_flatMap.mp (by simpa only [elementValuesOf] using mem)
  obtain ⟨v, hv, stored⟩ := mem_of_mapM_right h hv'
  rcases List.mem_append.mp mem with mem | mem
  · split at mem
    · rename_i same
      obtain rfl := List.mem_singleton.mp mem
      refine ⟨sourceId, same ▸ mapped, v, ?_, stored_same _ _ _ _ stored⟩
      simp only [elementValuesOf]
      exact List.mem_flatMap.mpr ⟨v, hv, by simp⟩
    · cases mem
  · obtain ⟨other, mapped, w', mem, same⟩ := element_found v v' stored w mem
    refine ⟨other, mapped, w', ?_, same⟩
    simp only [elementValuesOf]
    exact List.mem_flatMap.mpr ⟨v, hv, List.mem_append.mpr (.inr mem)⟩

theorem child_values : ∀ {fields : List Field} {values : List Value} {child : Field × Value},
    child ∈ fields.zip values → child.2 ∈ fieldValuesOf child.1.id fields values ∧
      ∀ id, ∀ w ∈ typeValuesOf id child.1.id child.1.type child.2, w ∈ fieldValuesOf id fields values
  | [], _, _, mem => by simp at mem
  | _ :: _, [], _, mem => by simp at mem
  | ⟨_, _, _, _⟩ :: _, _ :: _, _, mem => by
    simp only [List.zip_cons_cons, List.mem_cons] at mem
    rcases mem with rfl | mem
    · exact ⟨by simp [fieldValuesOf], fun id w hw => by simp [fieldValuesOf, hw]⟩
    · obtain ⟨value, nested⟩ := child_values mem
      exact ⟨by simp [fieldValuesOf, value], fun id w hw => by simp [fieldValuesOf, nested id w hw]⟩

mutual

/-- Every value that a reader finds for a nested column by ID is a value of its source field, also in lists and maps,
and in the sub-fields of a `file`.

No element is missing, because stored lists and maps have the same elements as the source: `stored_same`. -/
theorem nested_values_found_by_id {identityFields : List IdentityField} (id : FieldId) :
    ∀ (columnId sourceId : FieldId) (column source : IcebergType) (v stored : Value),
      StoresType identityFields columnId sourceId column source →
        storedValue? identityFields column source v = some stored → ∀ w ∈ typeValuesOf id columnId column stored,
          FoundIn identityFields id w fun id => typeValuesOf id sourceId source v
  | _, sourceId, .file, source, v, stored, stores, h, w, mem => by
    cases source <;> simp only [StoresType] at stores
    simp only [storedValue?, Option.some.injEq] at h
    subst h
    cases v <;> simp only [typeValuesOf, List.not_mem_nil] at mem ⊢
    obtain ⟨i, hi, rfl, found⟩ := subFieldValues_found sourceId mem
    exact ⟨_, stores i hi, w, found, sameValue_self w⟩
  | _, _, .struct columns, source, v, stored, stores, h, w, mem => by
    cases source <;> simp only [StoresType] at stores
    cases v <;> simp only [storedValue?, Option.some.injEq, Option.map_eq_some_iff] at h
    case struct.struct values =>
      obtain ⟨_, h, rfl⟩ := h
      simp only [typeValuesOf] at mem ⊢
      exact nested_fields_found id columns _ values _ stores h w mem
    all_goals subst h; simp [typeValuesOf] at mem
  | _, _, .list _ _ column, source, v, stored, stores, h, w, mem => by
    cases source <;> simp only [StoresType] at stores
    cases v <;> simp only [storedValue?, Option.some.injEq, Option.map_eq_some_iff] at h
    case list.list elements =>
      obtain ⟨_, h, rfl⟩ := h
      simp only [typeValuesOf] at mem ⊢
      exact elements_found stores.1
        (fun v v' h => nested_values_found_by_id id _ _ column _ v v' stores.2.2 h) h w mem
    all_goals subst h; simp [typeValuesOf] at mem
  | _, _, .map _ key _ _ value, source, v, stored, stores, h, w, mem => by
    cases source <;> simp only [StoresType] at stores
    cases v <;> simp only [storedValue?, Option.some.injEq, Option.bind_eq_bind, Option.bind_eq_some_iff,
      Option.pure_def] at h
    case map.map keys values =>
      obtain ⟨_, hk, _, hv, rfl⟩ := h
      simp only [typeValuesOf, List.mem_append] at mem ⊢
      rcases mem with mem | mem
      · obtain ⟨other, mapped, w', mem, same⟩ := elements_found stores.1
          (fun v v' h => nested_values_found_by_id id _ _ key _ v v' stores.2.1 h) hk w mem
        exact ⟨other, mapped, w', List.mem_append.mpr (.inl mem), same⟩
      · obtain ⟨other, mapped, w', mem, same⟩ := elements_found stores.2.2.1
          (fun v v' h => nested_values_found_by_id id _ _ value _ v v' stores.2.2.2.2 h) hv w mem
        exact ⟨other, mapped, w', List.mem_append.mpr (.inr mem), same⟩
    all_goals subst h; simp [typeValuesOf] at mem
  | _, _, .primitive _, _, _, _, _, _, _, mem | _, _, .variant, _, _, _, _, _, _, mem => by
    simp [typeValuesOf] at mem

theorem nested_fields_found {identityFields : List IdentityField} (id : FieldId) :
    ∀ (columns fields : List Field) (values stored : List Value), StoresFields identityFields columns fields →
      storedFields? identityFields columns (fields.zip values) = some stored → ∀ w ∈ fieldValuesOf id columns stored,
        FoundIn identityFields id w fun sourceId => fieldValuesOf sourceId fields values
  | [], _, _, _, _, _, _, mem => by simp [fieldValuesOf] at mem
  | ⟨columnId, _, _, type⟩ :: columns, fields, values, stored, stores, h, w, mem => by
    simp only [StoresFields] at stores
    obtain ⟨field, child, _, stores_type⟩ := stores.1
    simp only [storedFields?, Option.bind_eq_bind, Option.bind_eq_some_iff, Option.pure_def, Option.some.injEq] at h
    obtain ⟨pair, hp, v, stored_value, vs, rest, rfl⟩ := h
    obtain rfl := Option.some.inj (child.symm.trans (zip_find_field hp))
    obtain ⟨value, nested⟩ := child_values (List.mem_of_find?_eq_some hp)
    simp only [fieldValuesOf, List.mem_append] at mem
    rcases mem with (mem | mem) | mem
    · split at mem
      · rename_i same
        obtain rfl := List.mem_singleton.mp mem
        exact ⟨_, same ▸ (child_mapped child).2, _, value, stored_same _ _ _ _ stored_value⟩
      · cases mem
    · obtain ⟨other, mapped, w', mem, same⟩ :=
        nested_values_found_by_id id _ _ type pair.1.type pair.2 v stores_type stored_value w mem
      exact ⟨other, mapped, w', nested other w' mem, same⟩
    · exact nested_fields_found id columns fields values vs stores.2 rest w mem

end

end Iceberg.Index
