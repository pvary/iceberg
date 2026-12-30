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

import Iceberg.Index.Proofs.Source

/-!
# Example: Nested Fields

A table has the columns `id`, `s`, and `tags`. `s` is an optional struct with the fields `a` and `b`. `tags` is a list
of structs with the fields `k` and `v`. An index stores all columns, but not the fields `s.b` and `tags.element.v`:

* Each column stores the values of its source field: `source_matches`, `stored_rows`.
* A null struct is not mistaken for a struct with a null field: `null_struct_differs`.
* A reader finds the values of a field in a list by ID: `list_values_found`.
* Renaming fields, or adding a field to a struct, does not affect the index: `renamed_source_matches`.
* If `s.a` is dropped and added again, the index does not match, although the names and types are the same:
  `readded_field_does_not_match`.
-/

namespace Iceberg.Index.NestedFields

/-- The table schema. `aId` is the ID of `s.a`, and `added` are fields that are added to `s`. -/
def tableSchema (sName aName kName : String) (aId : FieldId) (added : List Field) : Schema :=
  { schemaId := 0
    fields := [⟨1, "id", true, .primitive .long⟩,
      ⟨2, sName, false,
        .struct ([⟨aId, aName, false, .primitive .long⟩, ⟨4, "b", false, .primitive .string⟩] ++ added)⟩,
      ⟨5, "tags", false,
        .list 6 true (.struct [⟨7, "v", false, .primitive .string⟩, ⟨8, kName, true, .primitive .string⟩])⟩] }

def source : Schema := tableSchema "s" "a" "k" 3 []

/-- The columns have other IDs than their source fields, for example `2` for `s.a`, and `3` for `s`. -/
def extractSchema : Schema :=
  { schemaId := 0
    fields := [⟨1, "id", true, .primitive .long⟩, ⟨3, "s", false, .struct [⟨2, "a", false, .primitive .long⟩]⟩,
      ⟨4, "tags", false, .list 5 true (.struct [⟨6, "k", true, .primitive .string⟩])⟩] }

def identityFields : List IdentityField := [⟨1, 1⟩, ⟨3, 2⟩, ⟨2, 3⟩, ⟨5, 4⟩, ⟨6, 5⟩, ⟨8, 6⟩]

theorem source_matches : MatchesSource identityFields source extractSchema := by
  intro column h
  simp only [extractSchema, List.mem_cons, List.not_mem_nil, or_false] at h
  rcases h with rfl | rfl | rfl
  · exact ⟨by decide, rfl⟩
  · exact ⟨by decide, ⟨_, rfl, by decide, rfl⟩, trivial⟩
  · exact ⟨by decide, rfl, by decide, ⟨_, rfl, by decide, rfl⟩, trivial⟩

/-! ## Values -/

def tag (v k : String) : Value := .struct [.string v, .string k]

/-- A row with a struct. -/
def structRow (id : Int) (a b : Value) (tags : List Value) : Row
  | 1 => .integral id
  | 2 => .struct [a, b]
  | 3 => a
  | 4 => b
  | 5 => .list tags
  | _ => .null

/-- A row in which `s` and `tags` are null. -/
def nullRow (id : Int) : Row
  | 1 => .integral id
  | _ => .null

/-- The index entry of a row. -/
def stored (row : Row) : Option IndexEntry :=
  extractSchema.fields.mapM fun column =>
    (sourceField? identityFields source column.id).bind fun nested =>
      storedValue? identityFields column.type nested.field.type (row nested.field.id)

/-- Structs in the index have only the mapped fields, also in the list. -/
theorem stored_rows :
    stored (structRow 7 (.integral 5) (.string "x") [tag "v1" "k1", tag "v2" "k2"]) =
        some [.integral 7, .struct [.integral 5], .list [.struct [.string "k1"], .struct [.string "k2"]]] ∧
      stored (structRow 8 .null (.string "x") []) = some [.integral 8, .struct [.null], .list []] ∧
        stored (nullRow 9) = some [.integral 9, .null, .null] := ⟨rfl, rfl, rfl⟩

/-- `s.a` is null in both index entries, but `s` is null only in the second one. -/
theorem null_struct_differs :
    let nullField : IndexEntry := [.integral 8, .struct [.null], .list []]
    let nullStruct : IndexEntry := [.integral 9, .null, .null]
    fieldValueOf 2 extractSchema.fields nullField = some .null ∧
      fieldValueOf 2 extractSchema.fields nullStruct = some .null ∧
        (fieldValueOf 3 extractSchema.fields nullField).map Value.isNull = some false ∧
          (fieldValueOf 3 extractSchema.fields nullStruct).map Value.isNull = some true := ⟨rfl, rfl, rfl, rfl⟩

/-- `tags.element.k` has the ID `8` in the table and `6` in the index. Both have the same values. -/
theorem list_values_found :
    let row := [.integral 7, .struct [.integral 5, .string "x"], .list [tag "v1" "k1", tag "v2" "k2"]]
    let entry := [.integral 7, .struct [.integral 5], .list [.struct [.string "k1"], .struct [.string "k2"]]]
    fieldValuesOf 8 source.fields row = [.string "k1", .string "k2"] ∧
      fieldValuesOf 6 extractSchema.fields entry = [.string "k1", .string "k2"] := by
  simp [source, tableSchema, extractSchema, tag, fieldValuesOf, typeValuesOf, elementValuesOf]

/-! ## Changes of the table schema -/

theorem renamed_source_matches :
    MatchesSource identityFields (tableSchema "t" "c" "key" 3 [⟨9, "d", true, .primitive .date⟩]) extractSchema := by
  intro column h
  simp only [extractSchema, List.mem_cons, List.not_mem_nil, or_false] at h
  rcases h with rfl | rfl | rfl
  · exact ⟨by decide, rfl⟩
  · exact ⟨by decide, ⟨_, rfl, by decide, rfl⟩, trivial⟩
  · exact ⟨by decide, rfl, by decide, ⟨_, rfl, by decide, rfl⟩, trivial⟩

/-- The new `s.a` has the same name and type, but another ID. -/
theorem readded_field_does_not_match :
    ¬ MatchesSource identityFields (tableSchema "s" "a" "k" 10 []) extractSchema := by
  intro matching
  obtain ⟨_, ⟨_, child, _⟩, _⟩ := matching _ (.tail _ (.head _))
  cases child

end Iceberg.Index.NestedFields
