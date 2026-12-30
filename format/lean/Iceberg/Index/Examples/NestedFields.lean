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

A table has the columns `id`, `s`, `tags`, and `doc`. `s` is an optional struct with the fields `a` and `b`. `tags` is a
list of structs with the fields `k` and `v`. `doc` is a `file`. An index stores all columns, but not the fields `s.b`
and `tags.element.v`:

* Each column stores the values of its source field: `source_matches`, `stored_rows`.
* A null struct is not mistaken for a struct with a null field: `null_struct_differs`.
* A reader finds the values of a field in a list by ID: `list_values_found`.
* The sub-fields of `doc` have no entry in `identity-fields`. Their IDs are assigned by offset in the table and in the
  index: `file_ids_by_offset`. A reader finds their values by offset: `file_values_found`. A sub-field can also be
  stored without the rest of the file: `sub_field_stored_alone`.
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
        .list 6 true (.struct [⟨7, "v", false, .primitive .string⟩, ⟨8, kName, true, .primitive .string⟩])⟩,
      ⟨9, "doc", false, .file⟩] }

def source : Schema := tableSchema "s" "a" "k" 3 []

/-- The columns have other IDs than their source fields, for example `2` for `s.a`, and `3` for `s`. -/
def extractSchema : Schema :=
  { schemaId := 0
    fields := [⟨1, "id", true, .primitive .long⟩, ⟨3, "s", false, .struct [⟨2, "a", false, .primitive .long⟩]⟩,
      ⟨4, "tags", false, .list 5 true (.struct [⟨6, "k", true, .primitive .string⟩])⟩, ⟨7, "doc", false, .file⟩] }

def identityFields : List IdentityField := [⟨1, 1⟩, ⟨3, 2⟩, ⟨2, 3⟩, ⟨5, 4⟩, ⟨6, 5⟩, ⟨8, 6⟩, ⟨9, 7⟩]

theorem source_matches : MatchesSource identityFields source extractSchema := by
  intro column h
  simp only [extractSchema, List.mem_cons, List.not_mem_nil, or_false] at h
  rcases h with rfl | rfl | rfl | rfl
  · exact ⟨by decide, rfl⟩
  · exact ⟨by decide, ⟨_, rfl, by decide, rfl⟩, trivial⟩
  · exact ⟨by decide, rfl, by decide, ⟨_, rfl, by decide, rfl⟩, trivial⟩
  · exact ⟨by decide, by show ∀ i < fileSubFields.length, _; decide⟩

/-! ## Values -/

def tag (v k : String) : Value := .struct [.string v, .string k]

/-- The sub-field values of a file that is stored externally. -/
def docValues (uri : String) : List Value := [.string uri, .null, .integral 10, .string "text/plain", .null, .null]

/-- A row with all columns. -/
def fullRow (id : Int) (a b : Value) (tags : List Value) (uri : String) : Row
  | 1 => .integral id
  | 2 => .struct [a, b]
  | 3 => a
  | 4 => b
  | 5 => .list tags
  | 9 => .struct (docValues uri)
  | 10 => .string uri
  | 12 => .integral 10
  | 13 => .string "text/plain"
  | _ => .null

/-- A row in which `s`, `tags`, and `doc` are null. -/
def nullRow (id : Int) : Row
  | 1 => .integral id
  | _ => .null

theorem rows_conform : (fullRow 7 (.integral 5) (.string "x") [tag "v1" "k1"] "s3://b/7.txt").Conforms source ∧
    (nullRow 9).Conforms source := by
  constructor
  · refine ⟨⟨by decide, trivial, by decide, ⟨rfl, by decide, trivial, by decide, trivial, trivial⟩, by decide, trivial,
      by decide, rfl, trivial⟩, by decide⟩
  · refine ⟨⟨by decide, trivial, by decide, ⟨rfl, trivial, rfl, trivial, trivial⟩, by decide, trivial, by decide, ?_,
      trivial⟩, by decide⟩
    intro field mem
    simp only [fileFields, fileSubFields, assignSubFieldIds, List.mem_cons, List.not_mem_nil, or_false] at mem
    rcases mem with rfl | rfl | rfl | rfl | rfl | rfl <;> rfl

/-- The index entry of a row. -/
def stored (row : Row) : Option IndexEntry :=
  extractSchema.fields.mapM fun column =>
    (sourceField? identityFields source column.id).bind fun nested =>
      storedValue? (withSubFields identityFields extractSchema) column.type nested.field.type (row nested.field.id)

/-- Structs in the index have only the mapped fields, also in the list. A file is stored as is. -/
theorem stored_rows :
    stored (fullRow 7 (.integral 5) (.string "x") [tag "v1" "k1", tag "v2" "k2"] "s3://b/7.txt") =
        some [.integral 7, .struct [.integral 5], .list [.struct [.string "k1"], .struct [.string "k2"]],
          .struct (docValues "s3://b/7.txt")] ∧
      stored (fullRow 8 .null (.string "x") [] "s3://b/8.txt") =
          some [.integral 8, .struct [.null], .list [], .struct (docValues "s3://b/8.txt")] ∧
        stored (nullRow 9) = some [.integral 9, .null, .null, .null] := ⟨rfl, rfl, rfl⟩

/-- `s.a` is null in both index entries, but `s` is null only in the second one. -/
theorem null_struct_differs :
    let nullField : IndexEntry := [.integral 8, .struct [.null], .list [], .null]
    let nullStruct : IndexEntry := [.integral 9, .null, .null, .null]
    fieldValueOf 2 extractSchema.fields nullField = some .null ∧
      fieldValueOf 2 extractSchema.fields nullStruct = some .null ∧
        (fieldValueOf 3 extractSchema.fields nullField).map Value.isNull = some false ∧
          (fieldValueOf 3 extractSchema.fields nullStruct).map Value.isNull = some true := ⟨rfl, rfl, rfl, rfl⟩

/-- `tags.element.k` has the ID `8` in the table and `6` in the index. Both have the same values. -/
theorem list_values_found :
    fieldValuesOf 8 [⟨5, "tags", false, .list 6 true
        (.struct [⟨7, "v", false, .primitive .string⟩, ⟨8, "k", true, .primitive .string⟩])⟩]
      [.list [tag "v1" "k1", tag "v2" "k2"]] = [.string "k1", .string "k2"] ∧
      fieldValuesOf 6 [⟨4, "tags", false, .list 5 true (.struct [⟨6, "k", true, .primitive .string⟩])⟩]
        [.list [.struct [.string "k1"], .struct [.string "k2"]]] = [.string "k1", .string "k2"] := by
  simp [tag, fieldValuesOf, typeValuesOf, elementValuesOf]

/-! ## The file -/

/-- `doc` has the ID `9` in the table and `7` in the index. In both, the next six IDs are assigned to its sub-fields. -/
theorem file_ids_by_offset :
    (fileFields 9).map (fun field => (field.id, field.name)) = [(10, "uri"), (11, "offset"), (12, "size"),
        (13, "content_type"), (14, "checksum"), (15, "inline")] ∧
      (fileFields 7).map (fun field => (field.id, field.name)) = [(8, "uri"), (9, "offset"), (10, "size"),
        (11, "content_type"), (12, "checksum"), (13, "inline")] ∧
        (∀ field ∈ fileFields 7, field.id ∈ extractSchema.allFields.map (·.field.id)) := by decide

/-- `doc.uri` has the ID `10` in the table and `8` in the index. -/
theorem file_values_found :
    let entry : IndexEntry := [.integral 7, .null, .null, .struct (docValues "s3://b/7.txt")]
    fieldValueOf 8 extractSchema.fields entry = some (.string "s3://b/7.txt") ∧
      fieldValueOf 10 extractSchema.fields entry = some (.integral 10) := ⟨rfl, rfl⟩

/-- An index on `doc.uri` that does not store the rest of the file. -/
theorem sub_field_stored_alone :
    MatchesSource [⟨10, 1⟩] source { schemaId := 0, fields := [⟨1, "uri", false, .primitive .string⟩] } := by
  intro column h
  obtain rfl := List.mem_singleton.mp h
  exact ⟨by decide, rfl⟩

/-! ## Changes of the table schema -/

theorem renamed_source_matches :
    MatchesSource identityFields (tableSchema "t" "c" "key" 3 [⟨16, "d", true, .primitive .date⟩]) extractSchema := by
  intro column h
  simp only [extractSchema, List.mem_cons, List.not_mem_nil, or_false] at h
  rcases h with rfl | rfl | rfl | rfl
  · exact ⟨by decide, rfl⟩
  · exact ⟨by decide, ⟨_, rfl, by decide, rfl⟩, trivial⟩
  · exact ⟨by decide, rfl, by decide, ⟨_, rfl, by decide, rfl⟩, trivial⟩
  · exact ⟨by decide, by show ∀ i < fileSubFields.length, _; decide⟩

/-- The new `s.a` has the same name and type, but another ID. -/
theorem readded_field_does_not_match :
    ¬ MatchesSource identityFields (tableSchema "s" "a" "k" 16 []) extractSchema := by
  intro matching
  obtain ⟨_, ⟨_, child, _⟩, _⟩ := matching _ (.tail _ (.head _))
  cases child

end Iceberg.Index.NestedFields
