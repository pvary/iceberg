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
# Proofs: Extract Schema Evolution

* Valid type promotions keep the order of values: `promotion_preserves_order`.
* Comparing a new extract schema with the last one is sufficient, because the last one widens all earlier ones:
  `compare_with_last_is_sufficient`. This includes schemas that the same commit removes: `added_schema_widens_earlier`.
* A region file that an extract uses can be read with any extract schema that is added later:
  `region_file_stays_readable`. The only exception is a date that is out of the range of the timestamp type that it is
  promoted to.
-/

open Iceberg.ExpressionLanguage (Context)

namespace Iceberg.Index

theorem widensTo_primitive {old new : PrimitiveType} :
    IcebergType.WidensTo (.primitive old) (.primitive new) ↔ old = new ∨ old.promotesTo (.primitive new) := by
  constructor
  · rintro (same | ⟨source, same, promotes⟩) <;> cases same
    · exact .inl rfl
    · exact .inr promotes
  · rintro (rfl | promotes)
    · exact .inl rfl
    · exact .inr ⟨old, rfl, promotes⟩

/-! ## Order of promoted values -/

/-- Whether promoted values are ordered like the original values. -/
def PreservesOrder (old new : IcebergType) : Prop :=
  ∀ a b a' b', old.admits false a → old.admits false b →
    old.promote new a = some a' → old.promote new b = some b' → a'.order? b' = a.order? b

theorem compareOfLessAndEq_mul (a b factor : Int) (positive : 0 < factor) :
    compareOfLessAndEq (a * factor) (b * factor) = compareOfLessAndEq a b := by
  have lt : a * factor < b * factor ↔ a < b := Int.mul_lt_mul_right positive
  have eq : a * factor = b * factor ↔ a = b := Int.mul_eq_mul_right_iff (Int.ne_of_gt positive)
  simp [compareOfLessAndEq, lt, eq]

/-- Valid type promotions preserve the order of values, so an ordering key field that is promoted keeps the order of
reused region files. -/
theorem promotion_preserves_order (old new : PrimitiveType)
    (valid : IcebergType.WidensTo (.primitive old) (.primitive new)) :
    PreservesOrder (.primitive old) (.primitive new) := by
  intro a b a' b' ha hb pa pb
  have valid := widensTo_primitive.mp valid
  have micros : (0 : Int) < microsPerDay := by decide
  have nanos : (0 : Int) < nanosPerDay := by decide
  cases old <;> cases new <;> simp [PrimitiveType.promotesTo] at valid <;>
    cases a <;> cases b <;>
    simp [IcebergType.admits, PrimitiveType.admits] at ha hb <;>
    simp [IcebergType.promote, PrimitiveType.promote, PrimitiveType.promotesTo] at pa pb <;>
    first
      | (obtain ⟨_, rfl⟩ := pa
         obtain ⟨_, rfl⟩ := pb
         simp [Value.order?, Value.compare?, compareOfLessAndEq_mul _ _ _ micros,
           compareOfLessAndEq_mul _ _ _ nanos]
         done)
      | (obtain ⟨_, rfl⟩ := pa; subst pb; rfl)
      | (obtain ⟨_, rfl⟩ := pb; subst pa; rfl)
      | (subst pa; subst pb; rfl)

/-! ## Statistics of promoted fields -/

theorem promote_null (old new : IcebergType) : old.promote new .null = some .null := by
  cases old <;> cases new <;> rfl

theorem primitive_promote_self (type : PrimitiveType) (v : Value) :
    (IcebergType.primitive type).promote (.primitive type) v = some v := by
  cases type <;> cases v <;> simp [IcebergType.promote, PrimitiveType.promote]

/-- Promoted values are in the same sort order as the original values, for all primitive types. -/
theorem promotion_keeps_sort_order {old new : PrimitiveType}
    (valid : IcebergType.WidensTo (.primitive old) (.primitive new)) {a b a' b' : Value}
    (ha : (IcebergType.primitive old).promote (.primitive new) a = some a')
    (hb : (IcebergType.primitive old).promote (.primitive new) b = some b') :
    a'.sortOrder? b' = a.sortOrder? b ∧ a'.isNull = a.isNull ∧ a'.isNaN = a.isNaN := by
  have micros : (0 : Int) < microsPerDay := by decide
  have nanos : (0 : Int) < nanosPerDay := by decide
  rcases widensTo_primitive.mp valid with rfl | promotes
  · rw [primitive_promote_self] at ha hb
    cases ha; cases hb
    exact ⟨rfl, rfl, rfl⟩
  · cases old <;> cases new <;> simp [PrimitiveType.promotesTo] at promotes <;>
      cases a <;> cases b <;>
      simp [IcebergType.promote, PrimitiveType.promote, PrimitiveType.promotesTo, promotes] at ha hb <;>
      first
        | (subst ha; subst hb; exact ⟨rfl, rfl, rfl⟩)
        | (obtain ⟨_, rfl⟩ := ha
           obtain ⟨_, rfl⟩ := hb
           simp [Value.sortOrder?, Value.compare?, Value.isNull, Value.isNaN, compareOfLessAndEq_mul _ _ _ micros,
             compareOfLessAndEq_mul _ _ _ nanos]
           done)
        | (obtain ⟨_, rfl⟩ := ha; subst hb; exact ⟨rfl, rfl, rfl⟩)
        | (obtain ⟨_, rfl⟩ := hb; subst ha; exact ⟨rfl, rfl, rfl⟩)

/-- Only a promotion of a date to a timestamp changes the representation of a value. -/
theorem promote_unchanged {source target : PrimitiveType} (not_micros : target ≠ .timestamp)
    (not_nanos : target ≠ .timestampNs) {v v' : Value} (h : source.promote target v = some v') :
    v' = v ∧ (source = target ∨ source.promotesTo (.primitive target)) := by
  unfold PrimitiveType.promote at h
  split at h
  · exact absurd rfl not_micros
  · exact absurd rfl not_nanos
  · split at h
    · rename_i valid
      exact ⟨(Option.some.inj h).symm, by simpa using valid⟩
    · cases h

/-- Converting a value to a type and promoting it later gives the same value as converting it to the later type. -/
theorem promote_twice {source old new : PrimitiveType} {v first direct : Value}
    (admitted : (IcebergType.primitive source).admits false v)
    (valid : IcebergType.WidensTo (.primitive old) (.primitive new))
    (h : (IcebergType.primitive source).promote (.primitive old) v = some first)
    (h' : (IcebergType.primitive source).promote (.primitive new) v = some direct) :
    (IcebergType.primitive old).promote (.primitive new) first = some direct := by
  rcases widensTo_primitive.mp valid with rfl | promotes
  · rw [primitive_promote_self, ← h, h']
  · by_cases null : v = .null
    · subst null
      rw [promote_null] at h h'
      cases h; cases h'
      exact promote_null _ _
    · have not_null {source target : PrimitiveType} :
          (IcebergType.primitive source).promote (.primitive target) v = source.promote target v := by
        cases v <;> first | exact absurd rfl null | simp [IcebergType.promote]
      rw [not_null] at h h'
      have not_micros : old ≠ .timestamp := by rintro rfl; simp [PrimitiveType.promotesTo] at promotes
      have not_nanos : old ≠ .timestampNs := by rintro rfl; simp [PrimitiveType.promotesTo] at promotes
      obtain ⟨rfl, rfl | widened⟩ := promote_unchanged not_micros not_nanos h
      · rw [not_null, h']
      · rw [not_null]
        -- A type that was promoted can be promoted again only if it is a decimal
        cases source with
        | unknown => cases first <;> simp_all [IcebergType.admits, PrimitiveType.admits]
        | decimal =>
          cases old <;> simp [PrimitiveType.promotesTo] at widened
          cases new <;> simp [PrimitiveType.promotesTo] at promotes
          obtain ⟨rfl, _⟩ := promote_unchanged (by simp) (by simp) h'
          simp [PrimitiveType.promote, PrimitiveType.promotesTo, promotes]
        | _ =>
          cases old <;> simp [PrimitiveType.promotesTo] at widened <;>
            simp [PrimitiveType.promotesTo] at promotes

/-! ## Evolution is transitive -/

theorem promotesTo_trans (a b : PrimitiveType) (c : IcebergType) (hab : a.promotesTo (.primitive b))
    (hbc : b.promotesTo c) : a.promotesTo c := by
  cases a <;> cases b <;> simp_all [PrimitiveType.promotesTo]
  all_goals (split at hbc <;> simp_all <;> omega)

theorem widensTo_trans {a b c : IcebergType} (hab : a.WidensTo b) (hbc : b.WidensTo c) : a.WidensTo c := by
  rcases hab with rfl | ⟨source, rfl, promotes⟩
  · exact hbc
  · rcases hbc with rfl | ⟨middle, rfl, promotes'⟩
    · exact .inr ⟨source, rfl, promotes⟩
    · exact .inr ⟨source, rfl, promotesTo_trans source middle c promotes promotes'⟩

mutual

theorem typeEvolvesTo_refl : ∀ type, TypeEvolvesTo type type
  | .primitive _ => widensTo_primitive.mpr (.inl rfl)
  | .variant | .file => trivial
  | .struct fields => fieldsEvolveTo_refl fields
  | .list _ _ element => ⟨rfl, id, typeEvolvesTo_refl element⟩
  | .map _ key _ _ value => ⟨rfl, typeEvolvesTo_refl key, rfl, id, typeEvolvesTo_refl value⟩

theorem fieldsEvolveTo_refl : ∀ fields, FieldsEvolveTo fields fields
  | [] => trivial
  | ⟨_, _, _, type⟩ :: fields => ⟨rfl, rfl, id, typeEvolvesTo_refl type, fieldsEvolveTo_refl fields⟩

end

mutual

theorem typeEvolvesTo_trans : ∀ a b c, TypeEvolvesTo a b → TypeEvolvesTo b c → TypeEvolvesTo a c
  | .primitive a, b, c, hab, hbc => by
    cases b with
    | primitive b =>
      cases c with
      | primitive c =>
        simp only [TypeEvolvesTo, widensTo_primitive] at hab hbc ⊢
        rcases hab with rfl | hab
        · exact hbc
        · rcases hbc with rfl | hbc
          · exact .inr hab
          · exact .inr (promotesTo_trans a b _ hab hbc)
      | variant =>
        cases b <;> simp only [TypeEvolvesTo] at hbc
        cases a <;> simp_all [TypeEvolvesTo, widensTo_primitive, PrimitiveType.promotesTo]
      | _ => cases b <;> exact hbc.elim
    | variant =>
      cases a <;> simp only [TypeEvolvesTo] at hab
      cases c <;> simp only [TypeEvolvesTo] at hbc ⊢
    | _ => cases a <;> simp only [TypeEvolvesTo] at hab
  | .variant, b, c, hab, hbc | .file, b, c, hab, hbc => by
    cases b <;> simp only [TypeEvolvesTo] at hab
    exact hbc
  | .struct _, b, c, hab, hbc => by
    cases b <;> simp only [TypeEvolvesTo] at hab
    cases c <;> simp only [TypeEvolvesTo] at hbc ⊢
    exact fieldsEvolveTo_trans _ _ _ hab hbc
  | .list _ _ _, b, c, hab, hbc => by
    cases b <;> simp only [TypeEvolvesTo] at hab
    cases c <;> simp only [TypeEvolvesTo] at hbc ⊢
    exact ⟨hbc.1.trans hab.1, hab.2.1 ∘ hbc.2.1, typeEvolvesTo_trans _ _ _ hab.2.2 hbc.2.2⟩
  | .map _ _ _ _ _, b, c, hab, hbc => by
    cases b <;> simp only [TypeEvolvesTo] at hab
    cases c <;> simp only [TypeEvolvesTo] at hbc ⊢
    obtain ⟨key_id, key, value_id, required, value⟩ := hab
    obtain ⟨key_id', key', value_id', required', value'⟩ := hbc
    exact ⟨key_id'.trans key_id, typeEvolvesTo_trans _ _ _ key key', value_id'.trans value_id, required ∘ required',
      typeEvolvesTo_trans _ _ _ value value'⟩

theorem fieldsEvolveTo_trans : ∀ a b c, FieldsEvolveTo a b → FieldsEvolveTo b c → FieldsEvolveTo a c
  | [], b, c, hab, hbc => by
    cases b <;> simp only [FieldsEvolveTo] at hab
    exact hbc
  | ⟨_, _, _, _⟩ :: _, b, c, hab, hbc => by
    rcases b with _ | ⟨⟨_, _, _, _⟩, _⟩ <;> simp only [FieldsEvolveTo] at hab
    rcases c with _ | ⟨⟨_, _, _, _⟩, _⟩ <;> simp only [FieldsEvolveTo] at hbc ⊢
    obtain ⟨id, name, required, type, rest⟩ := hab
    obtain ⟨id', name', required', type', rest'⟩ := hbc
    exact ⟨id'.trans id, name'.trans name, required ∘ required', typeEvolvesTo_trans _ _ _ type type',
      fieldsEvolveTo_trans _ _ _ rest rest'⟩

end

theorem schemaEvolvesTo_refl (schema : Schema) : SchemaEvolvesTo schema schema := fieldsEvolveTo_refl _

theorem schemaEvolvesTo_trans (a b c : Schema) (hab : SchemaEvolvesTo a b) (hbc : SchemaEvolvesTo b c) :
    SchemaEvolvesTo a c := fieldsEvolveTo_trans _ _ _ hab hbc

/-- A schema that widens the last extract schema widens all of them. -/
theorem evolves_from_last {schemas : List Schema} {new : Schema} (evolved : schemas.Pairwise SchemaEvolvesTo)
    (last_evolves : ∀ last ∈ schemas.getLast?, SchemaEvolvesTo last new) :
    ∀ schema ∈ schemas, SchemaEvolvesTo schema new := by
  intro schema mem
  obtain ⟨earlier, last, split⟩ := List.eq_nil_or_concat schemas |>.resolve_left (List.ne_nil_of_mem mem)
  rw [List.concat_eq_append] at split
  subst split
  have last_evolves := last_evolves last (by simp)
  rcases List.mem_append.mp mem with mem | mem
  · exact schemaEvolvesTo_trans _ _ _ ((List.pairwise_append.mp evolved).2.2 _ mem _ (.head _)) last_evolves
  · exact List.mem_singleton.mp mem ▸ last_evolves

/-- Comparing a new extract schema with the last one is sufficient. -/
theorem compare_with_last_is_sufficient (schemas : List Schema) (new : Schema)
    (evolved : schemas.Pairwise SchemaEvolvesTo) (last_evolves : ∀ last ∈ schemas.getLast?, SchemaEvolvesTo last new) :
    (schemas ++ [new]).Pairwise SchemaEvolvesTo :=
  List.pairwise_append.mpr ⟨evolved, List.pairwise_singleton _ _, fun schema mem _ added =>
    List.mem_singleton.mp added ▸ evolves_from_last evolved last_evolves schema mem⟩

/-- An extract schema that a commit adds widens every earlier one, including those that the same commit removes. -/
theorem added_schema_widens_earlier {Expr : Type} {old new : IndexMetadata Expr} {location : Location}
    (update : ValidUpdate old new location) (evolved : old.schemas.Pairwise SchemaEvolvesTo) {schema added : Schema}
    (earlier : schema ∈ old.schemas) (is_new : added ∈ new.schemas) (not_old : added ∉ old.schemas) :
    SchemaEvolvesTo schema added := by
  obtain ⟨kept, appended, split, sublist, compared⟩ := update.schemas_appended
  have mem : added ∈ appended :=
    (List.mem_append.mp (split ▸ is_new)).resolve_left fun h => not_old (sublist.subset h)
  exact evolves_from_last evolved (fun last h => compared last h added mem) schema earlier

/-! ## Reading values with a later type -/

mutual

/-- Whether every date that is promoted to a timestamp type is in the range of that type. -/
def DatesInRange : IcebergType → IcebergType → Value → Prop
  | .primitive .date, .primitive .timestamp, .integral days => fitsLong (days * microsPerDay)
  | .primitive .date, .primitive .timestampNs, .integral days => fitsLong (days * nanosPerDay)
  | .struct old, .struct new, .struct values => FieldDatesInRange old new values
  | .list _ _ old, .list _ _ new, .list values => ∀ v ∈ values, DatesInRange old new v
  | .map _ oldKey _ _ oldValue, .map _ newKey _ _ newValue, .map keys values =>
    (∀ k ∈ keys, DatesInRange oldKey newKey k) ∧ ∀ v ∈ values, DatesInRange oldValue newValue v
  | _, _, _ => True

def FieldDatesInRange : List Field → List Field → List Value → Prop
  | ⟨_, _, _, old⟩ :: olds, ⟨_, _, _, new⟩ :: news, v :: values =>
    DatesInRange old new v ∧ FieldDatesInRange olds news values
  | _, _, _ => True

end

theorem primitive_readable (old new : PrimitiveType)
    (evolves : IcebergType.WidensTo (.primitive old) (.primitive new)) (v : Value)
    (admitted : old.admits v) (in_range : DatesInRange (.primitive old) (.primitive new) v) :
    ∃ v', old.promote new v = some v' ∧ new.admits v' := by
  rcases widensTo_primitive.mp evolves with rfl | promotes
  · cases old <;> cases v <;> simp_all [PrimitiveType.admits, PrimitiveType.promote]
  · cases old <;> cases new <;> simp only [PrimitiveType.promotesTo, Bool.false_eq_true] at promotes <;>
      cases v <;> simp only [PrimitiveType.admits, Bool.false_eq_true] at admitted
    · rename_i v
      refine ⟨.integral v, by simp [PrimitiveType.promote, PrimitiveType.promotesTo], ?_⟩
      simp only [PrimitiveType.admits, fitsInt, fitsLong, Bool.and_eq_true, decide_eq_true_eq] at admitted ⊢
      omega
    · rename_i v
      exact ⟨.floating v, by simp [PrimitiveType.promote, PrimitiveType.promotesTo], rfl⟩
    · rename_i p s p' s' v
      simp only [Bool.and_eq_true, decide_eq_true_eq] at promotes
      refine ⟨.integral v, by simp [PrimitiveType.promote, PrimitiveType.promotesTo, promotes], ?_⟩
      simp only [PrimitiveType.admits, decide_eq_true_eq] at admitted ⊢
      exact Nat.lt_of_lt_of_le admitted (Nat.pow_le_pow_right (by decide) (Nat.le_of_lt promotes.1))
    · rename_i days
      simp only [DatesInRange] at in_range
      exact ⟨.integral (days * microsPerDay), by simp [PrimitiveType.promote, in_range], in_range⟩
    · rename_i days
      simp only [DatesInRange] at in_range
      exact ⟨.integral (days * nanosPerDay), by simp [PrimitiveType.promote, in_range], in_range⟩

theorem mapM_readable {f : Value → Option Value} {p : Value → Bool} {l : List Value}
    (h : ∀ v ∈ l, ∃ v', f v = some v' ∧ p v') : ∃ r, l.mapM f = some r ∧ r.length = l.length ∧ r.all p := by
  obtain ⟨r, hr, length⟩ := mapM_isSome (f := f) fun v mem => by obtain ⟨_, hv, _⟩ := h v mem; simp [hv]
  refine ⟨r, hr, length, List.all_eq_true.mpr fun v' mem => ?_⟩
  obtain ⟨v, hv, read⟩ := mem_of_mapM_right hr mem
  obtain ⟨_, read', admitted⟩ := h v hv
  exact Option.some.inj (read'.symm.trans read) ▸ admitted

mutual

/-- A value that is written with a type can be read with any type that it evolves to. -/
theorem type_readable : ∀ (old new : IcebergType) (v : Value) (required required' : Bool), TypeEvolvesTo old new →
    (required' = true → required = true) → old.admits required v → DatesInRange old new v →
      ∃ v', old.promote new v = some v' ∧ new.admits required' v'
  | old, new, .null, required, required', _, weaker, admitted, _ => by
    refine ⟨.null, promote_null old new, ?_⟩
    rw [admits_null] at admitted ⊢
    cases required' <;> cases required <;> simp_all
  | .primitive old, new, v, _, required', evolves, _, admitted, in_range => by
    cases new with
    | primitive new =>
      cases v with
      | null => exact ⟨.null, rfl, by cases required' <;> simp_all [IcebergType.admits]⟩
      | _ =>
        obtain ⟨v', promoted, admitted'⟩ := primitive_readable old new evolves _ admitted in_range
        refine ⟨v', promoted, ?_⟩
        cases v' <;> first | exact admitted' | (cases new <;> simp [PrimitiveType.admits] at admitted')
    | variant =>
      cases old <;> simp only [TypeEvolvesTo] at evolves
      cases v <;> simp [IcebergType.admits, PrimitiveType.admits] at admitted
      exact ⟨.null, rfl, by cases required' <;> simp_all [IcebergType.admits]⟩
    | _ => cases old <;> exact evolves.elim
  | .variant, new, v, _, required', evolves, weaker, admitted, _
  | .file, new, v, _, required', evolves, weaker, admitted, _ => by
    cases new <;> simp only [TypeEvolvesTo] at evolves
    cases v <;> simp only [IcebergType.admits, Bool.false_eq_true, Bool.not_eq_true'] at admitted
    · exact ⟨.null, rfl, by cases required' <;> simp_all [IcebergType.admits]⟩
    · exact ⟨_, rfl, by first | rfl | exact admitted⟩
  | .struct old, new, v, _, required', evolves, weaker, admitted, in_range => by
    cases new <;> simp only [TypeEvolvesTo] at evolves
    cases v <;> simp only [IcebergType.admits, Bool.false_eq_true, Bool.not_eq_true'] at admitted
    · exact ⟨.null, rfl, by cases required' <;> simp_all [IcebergType.admits]⟩
    · obtain ⟨values, promoted, admitted'⟩ := fields_readable _ _ _ evolves admitted in_range
      exact ⟨.struct values, by simp [IcebergType.promote, promoted], admitted'⟩
  | .list _ _ old, new, v, _, required', evolves, weaker, admitted, in_range => by
    cases new <;> simp only [TypeEvolvesTo] at evolves
    cases v <;> simp only [IcebergType.admits, Bool.false_eq_true, Bool.not_eq_true'] at admitted
    · exact ⟨.null, rfl, by cases required' <;> simp_all [IcebergType.admits]⟩
    · obtain ⟨values, promoted, _, all⟩ := mapM_readable fun v mem =>
        type_readable old _ v _ _ evolves.2.2 evolves.2.1 (List.all_eq_true.mp admitted v mem) (in_range v mem)
      exact ⟨.list values, by simp [IcebergType.promote, promoted], all⟩
  | .map _ oldKey _ _ oldValue, new, v, _, required', evolves, weaker, admitted, in_range => by
    cases new <;> simp only [TypeEvolvesTo] at evolves
    cases v <;> simp only [IcebergType.admits, Bool.false_eq_true, Bool.not_eq_true', Bool.and_eq_true,
      beq_iff_eq] at admitted
    · exact ⟨.null, rfl, by cases required' <;> simp_all [IcebergType.admits]⟩
    · obtain ⟨_, key, _, required, value⟩ := evolves
      obtain ⟨⟨length, keys_admitted⟩, values_admitted⟩ := admitted
      obtain ⟨keys, promoted_keys, length_keys, all_keys⟩ := mapM_readable fun v mem =>
        type_readable oldKey _ v _ true key id (List.all_eq_true.mp keys_admitted v mem) (in_range.1 v mem)
      obtain ⟨values, promoted_values, length_values, all_values⟩ := mapM_readable fun v mem =>
        type_readable oldValue _ v _ _ value required (List.all_eq_true.mp values_admitted v mem) (in_range.2 v mem)
      refine ⟨.map keys values, by simp [IcebergType.promote, promoted_keys, promoted_values], ?_⟩
      simp only [IcebergType.admits, Bool.and_eq_true, beq_iff_eq]
      exact ⟨⟨by omega, all_keys⟩, all_values⟩

/-- Struct values can be read with any fields that their fields evolve to. -/
theorem fields_readable : ∀ (old new : List Field) (values : List Value), FieldsEvolveTo old new →
    fieldsAdmit old values → FieldDatesInRange old new values →
      ∃ values', promoteFields old new values = some values' ∧ fieldsAdmit new values'
  | [], new, values, evolve, admitted, _ => by
    cases new <;> simp only [FieldsEvolveTo] at evolve
    cases values <;> simp only [fieldsAdmit, Bool.false_eq_true] at admitted
    exact ⟨[], rfl, rfl⟩
  | ⟨_, _, _, old⟩ :: olds, new, values, evolve, admitted, in_range => by
    rcases new with _ | ⟨⟨_, _, _, new⟩, news⟩ <;> simp only [FieldsEvolveTo] at evolve
    rcases values with _ | ⟨v, values⟩ <;> simp only [fieldsAdmit, Bool.false_eq_true, Bool.and_eq_true] at admitted
    obtain ⟨_, _, required, type, rest⟩ := evolve
    obtain ⟨v', promoted, admitted'⟩ := type_readable old new v _ _ type required admitted.1 in_range.1
    obtain ⟨values', promoted_rest, admitted_rest⟩ := fields_readable olds news values rest admitted.2 in_range.2
    exact ⟨v' :: values', by simp [promoteFields, promoted, promoted_rest],
      by simp [fieldsAdmit, admitted', admitted_rest]⟩

end

/-! ## Reading region files with a later extract schema -/

/-- The index entries of a region file can be read with any schema that the schema of the file evolves to. -/
theorem region_file_readable (file : RegionFile) (schema : Schema) (evolves : SchemaEvolvesTo file.schema schema)
    (conform : ∀ entry ∈ file.entries, fieldsAdmit file.schema.fields entry)
    (in_range : ∀ entry ∈ file.entries, FieldDatesInRange file.schema.fields schema.fields entry) :
    ∃ entries, file.entries.mapM (promoteFields file.schema.fields schema.fields) = some entries ∧
      ∀ entry ∈ entries, fieldsAdmit schema.fields entry := by
  obtain ⟨entries, read, _⟩ := mapM_isSome (f := promoteFields file.schema.fields schema.fields) (l := file.entries)
    fun entry mem => by
      obtain ⟨_, read, _⟩ := fields_readable _ _ entry evolves (conform entry mem) (in_range entry mem)
      simp [read]
  refine ⟨entries, read, fun entry mem => ?_⟩
  obtain ⟨written, hw, promoted⟩ := mem_of_mapM_right read mem
  obtain ⟨entry', promoted', admitted⟩ := fields_readable _ _ written evolves (conform written hw) (in_range written hw)
  exact Option.some.inj (promoted.symm.trans promoted') ▸ admitted

/-- A region file that an extract uses can be read with every extract schema that is added later, unless a date is out
of range. -/
theorem region_file_stays_readable {Expr : Type} [ExpressionLanguage Expr] {context : Context Expr}
    {old new : IndexMetadata Expr} {location : Location} (update : ValidUpdate old new location) (wf : old.WellFormed)
    {schema : Schema} (used : schema ∈ old.schemas) {region : Region} (valid : region.Valid context old schema)
    {added : Schema} (is_new : added ∈ new.schemas) (not_old : added ∉ old.schemas)
    (in_range : ∀ entry ∈ region.file.entries, FieldDatesInRange region.file.schema.fields added.fields entry) :
    SchemaEvolvesTo region.file.schema added ∧
      ∃ entries, region.file.entries.mapM (promoteFields region.file.schema.fields added.fields) = some entries ∧
        ∀ entry ∈ entries, fieldsAdmit added.fields entry := by
  have evolves := schemaEvolvesTo_trans _ _ _ valid.schema_not_newer
    (added_schema_widens_earlier update wf.schemas_evolve used is_new not_old)
  exact ⟨evolves, region_file_readable _ _ evolves valid.file_entries_conform in_range⟩

end Iceberg.Index
