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

import Iceberg.Expressions

/-!
# Table Specification: Metadata

A partial model of `spec.md`. It covers sorting, encryption keys, content stats, stats-only fields, and snapshots, as
far as other specifications refer to them.

This file is separate from `Iceberg.Table.Types`, because it depends on expressions, which depend on types.
-/

namespace Iceberg

/-! ## Sorting -/

/-- The position of a value in `-NaN < -Infinity < -value < -0.0 < 0.0 < value < Infinity < NaN`. The last component
orders the two zeros. -/
def FloatValue.position : FloatValue → (Int × Rat) × Nat
  | .nan true => ((-2, 0), 0)
  | .infinity true => ((-1, 0), 0)
  | .negativeZero => ((0, 0), 0)
  | .finite value => ((0, value), 1)
  | .infinity false => ((1, 0), 0)
  | .nan false => ((2, 0), 0)

def FloatValue.order (a b : FloatValue) : Ordering :=
  (compareNumbers a.position.1 b.position.1).then (compareOfLessAndEq a.position.2 b.position.2)

/-- Compares two non-null values of the same type in sort order. The result is `none` if no order is defined. -/
def Value.sortOrder? : Value → Value → Option Ordering
  | .floating a, .floating b => some (a.order b)
  | a, b => a.compare? b

/-! ## Encryption keys -/

structure EncryptionKey where
  keyId : String
  encryptedKeyMetadata : String
  encryptedById : Option String
  properties : Properties

/-! ## Content stats -/

/-- Statistics of one field, stored in `content_stats`. A missing metric is unknown. -/
structure FieldStats where
  fieldId : FieldId
  /-- The type that the bounds are stored as, which is part of the schema of the file. -/
  type : IcebergType
  lowerBound : Option Value
  upperBound : Option Value
  tightBounds : Option Bool
  valueCount : Option Nat
  nullValueCount : Option Nat
  nanValueCount : Option Nat
  avgValueSizeInBytes : Option Nat

/-- Reads statistics with bounds of another type, to which the stored type was promoted after the file was written. A
bound that is out of range is unknown. -/
def FieldStats.readAs (stats : FieldStats) (type : IcebergType) : FieldStats :=
  { stats with
    type
    lowerBound := stats.lowerBound.bind (stats.type.promote type)
    upperBound := stats.upperBound.bind (stats.type.promote type) }

/-- The ID of the stats struct of a field in `content_stats`. -/
def statsBaseId (id : FieldId) : Nat := 10000 + 200 * id

/-- Whether `content_stats` can store statistics for a field. -/
def canStoreStats (id : FieldId) : Bool := statsBaseId id + 200 ≤ 200000000

/-- Whether statistics describe the values of a field, which have the type of the bounds. Bounds of values without a
defined order are not checked. -/
structure FieldStats.Describes (stats : FieldStats) (values : List Value) : Prop where
  lower_bound : ∀ bound, stats.lowerBound = some bound → bound.isNull = false ∧ bound.isNaN = false ∧
    ∀ v ∈ values, v.isNull = false → v.isNaN = false → v.sortOrder? bound ≠ some .lt
  upper_bound : ∀ bound, stats.upperBound = some bound → bound.isNull = false ∧ bound.isNaN = false ∧
    ∀ v ∈ values, v.isNull = false → v.isNaN = false → v.sortOrder? bound ≠ some .gt
  tight_bounds : stats.tightBounds = some true →
    (∀ bound, stats.lowerBound = some bound → bound ∈ values) ∧
    (∀ bound, stats.upperBound = some bound → bound ∈ values)
  value_count : ∀ count, stats.valueCount = some count → count = values.length
  null_value_count : ∀ count, stats.nullValueCount = some count → count = values.countP Value.isNull
  nan_value_count : ∀ count, stats.nanValueCount = some count → count = values.countP Value.isNaN

/-! ## Stats-only fields -/

/-- How the value of a stats-only field is derived. -/
inductive StatsFieldType where
  | partitionValue
  | exprValue
  deriving Repr, DecidableEq

/-- A field that is tracked by statistics but not stored in data files.

The model covers `expr-value`. The partition field of a `partition-value` is not modeled. -/
structure StatsField (Expr : Type) where
  fieldId : FieldId
  type : StatsFieldType
  dataType : IcebergType
  expr : Expr

/-! ## Snapshots -/

/-- The values of one row by field ID, including nested fields and the metadata columns of the row. -/
abbrev Row := FieldId → Value

mutual

/-- Whether the nested fields of a struct or file have the values that the row has for them. All fields of a null struct
or file are null. `fieldId` is the ID of the field that has the type. -/
def Row.ConformsNested (row : Row) (fieldId : FieldId) : IcebergType → Value → Prop
  | .struct fields, .struct values => values = fields.map (fun field => row field.id) ∧ row.ConformsFields fields
  | .struct fields, _ => row.NullFields fields
  | .file, .struct values => values = (fileFields fieldId).map fun field => row field.id
  | .file, _ => ∀ field ∈ fileFields fieldId, row field.id = .null
  | _, _ => True

/-- Whether the values of a row belong to the types of the fields of a struct that is not null. -/
def Row.ConformsFields (row : Row) : List Field → Prop
  | [] => True
  | ⟨id, _, required, type⟩ :: fields =>
    type.admits required (row id) ∧ row.ConformsNested id type (row id) ∧ row.ConformsFields fields

def Row.NullFields (row : Row) : List Field → Prop
  | [] => True
  | ⟨id, _, _, type⟩ :: fields => row id = .null ∧ row.ConformsNested id type .null ∧ row.NullFields fields

end

/-- Whether the values of a row belong to the types of its columns. -/
structure Row.Conforms (schema : Schema) (row : Row) : Prop where
  table_fields : row.ConformsFields schema.fields
  metadata_columns : ∀ column ∈ metadataColumns, ∀ type ∈ column.type,
    (IcebergType.primitive type).admits false (row column.id)

structure Snapshot where
  snapshotId : Int
  schemaId : Option Nat
  keyId : Option String
  /-- The live rows of the snapshot. Their order has no meaning. -/
  liveRows : List Row

structure Table where
  tableUuid : String
  schemas : List Schema
  snapshots : List Snapshot

def Table.schemaOf? (table : Table) (snapshot : Snapshot) : Option Schema :=
  snapshot.schemaId.bind fun id => table.schemas.find? (·.schemaId == id)

end Iceberg
