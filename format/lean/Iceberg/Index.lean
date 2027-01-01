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

import Iceberg.Table.Metadata

/-!
# Index Specification

A formal model of `index-spec.md`. This file contains the rules of the specification only. The rest is in other files:

* `Iceberg/Table` and `Iceberg/Expressions.lean`: the parts of `spec.md` and `expressions-spec.md` that it refers to.
* `Iceberg/Index/Reader.lean`: how a reader uses an index.
* `Iceberg/Index/Writer.lean`: how a writer creates an extract.
* `Iceberg/Index/Proofs`: theorems.
* `Iceberg/Index/Examples`: examples, including Appendix C.

The specification is modeled as follows:

* Data that the specification stores is a `structure` whose fields follow the tables of the specification.
* Each normative statement is a named field of a `Prop`-valued structure, such as `IndexMetadata.WellFormed`.
* Commits and concurrency are a transition system, `IndexState.Step`. The source table changes at the same time, see
  `System.Step`.

## Not modeled

* JSON, Avro, Parquet, and ORC encodings. A missing optional list is an empty list.
* The expression language, which is the interface `ExpressionLanguage`.
* Key management. A file only records whether it is encrypted.
* Resolving the `uri` of a `file` value against the location of the source table. An index stores the `uri` as is.

## Assumptions

The model takes the following for granted. A theorem says nothing about an index for which one of them does not hold:

* All engines compare and promote values in the same way.
* Values belong to their declared types: the values of a source row to the types of the table schema (`Row.Conforms`),
  and the result of an expression to its result type (`LawfulExpressionLanguage`). Theorems that need this have it as a
  condition.
* A snapshot ID always identifies the same rows and schema, and is not reused after the snapshot expires.
* Where the specification says that a file name or an `extract-id` must be unique, it is also not reused after the file
  is deleted or the extract is removed.
* A file has only one location. Two locations that differ after they are resolved, such as `s3://b/x` and `s3a://b/x`,
  are different files. Otherwise, a file could be deleted while an extract references it by its other location.
* Files are read as they were written, and are not deleted while a reader uses them.
* A commit succeeds only if all files that the new index metadata references exist at that time.

## Interpretations

Where `index-spec.md` leaves a choice open, this model uses the following reading:

* Promoting `unknown` to a type with nested fields changes the nesting of an extract schema and is not allowed.
-/

namespace Iceberg

/-- Compares two values of the same type in index order. Nulls are first.

The result is `none` if the type cannot be used in an ordering key. -/
def Value.order? : Value → Value → Option Ordering
  | .null, .null => some .eq
  | .null, _ => some .lt
  | _, .null => some .gt
  -- Not allowed in ordering keys. Filters treat `-0.0` and `0.0` as equal, but index order must not.
  | .floating _, .floating _ => none
  | a, b => a.compare? b

/-- Whether a primitive type can be used in an ordering key. -/
def PrimitiveType.isOrdered : PrimitiveType → Bool
  | .float => false
  | .double => false
  | .geometry _ => false
  | .geography _ _ => false
  | _ => true

open ExpressionLanguage (Context)

namespace Index

/-! ## Index definition -/

inductive IndexType where
  | scalar
  deriving Repr, DecidableEq

/-- The name that writers must write. -/
def IndexType.name : IndexType → String
  | .scalar => "scalar"

/-- Reads an `index-type`, ignoring case. The result is `none` for a type that this specification does not define. -/
def IndexType.parse? (name : String) : Option IndexType :=
  if name.toLower == IndexType.scalar.name then some .scalar else none

/-- Maps a source field to its identity column in the extract schema. -/
structure IdentityField where
  sourceId : FieldId
  fieldId : FieldId
  deriving Repr, DecidableEq

/-- Metadata columns that do not describe a live row of one snapshot. -/
def excludedMetadataColumns : List String := [
  "_deleted", "_partition", "_change_type", "_change_ordinal", "_commit_snapshot_id", "file_path", "pos", "row"]

/-- Metadata columns that can be the source field of an identity column. -/
def indexableMetadataColumns : List MetadataColumn :=
  metadataColumns.filter fun column => !excludedMetadataColumns.contains column.name

/-! ### Extract schema -/

/-- Whether `identity-fields` maps a source field to a column. -/
def isMapped (identityFields : List IdentityField) (sourceId columnId : FieldId) : Bool :=
  identityFields.contains { sourceId, fieldId := columnId }

/-- The source table field of a top-level column, or `none` for a metadata column. Fields nested in a list or map do not
have one value per row, so they cannot be used. -/
def sourceField? (identityFields : List IdentityField) (source : Schema) (columnId : FieldId) : Option NestedField :=
  source.allFields.find? fun nested => nested.singleValued && isMapped identityFields nested.field.id columnId

/-- The direct child of a source struct that is mapped to a column. -/
def sourceChild? (identityFields : List IdentityField) (fields : List Field) (columnId : FieldId) : Option Field :=
  fields.find? fun field => isMapped identityFields field.id columnId

/-- Whether a column has the type `file`. -/
def isFileColumn (schema : Schema) (columnId : FieldId) : Bool :=
  schema.allFields.any fun nested => nested.field.id == columnId && nested.field.type matches .file

/-- The entries of `identity-fields`, and an entry for each sub-field of a `file` column. These are not part of
`identity-fields`, because a sub-field maps to the source sub-field with the same offset. -/
def withSubFields (identityFields : List IdentityField) (schema : Schema) : List IdentityField :=
  identityFields.flatMap fun identity =>
    if isFileColumn schema identity.fieldId then
      identity :: (List.range fileSubFields.length).map fun i =>
        { sourceId := identity.sourceId + (i + 1), fieldId := identity.fieldId + (i + 1) }
    else
      [identity]

mutual

/-- Whether a column type can store the values of a source table field. `id` and `sourceId` are the IDs of the column
and its source field. -/
def StoresType (identityFields : List IdentityField) (id sourceId : FieldId) : IcebergType → IcebergType → Prop
  | .primitive column, .primitive source => column = source
  | .variant, .variant => True
  | .file, .file => ∀ i < fileSubFields.length, isMapped identityFields (sourceId + (i + 1)) (id + (i + 1))
  | .struct columns, .struct fields => StoresFields identityFields columns fields
  | .list elementId required column, .list sourceElementId sourceRequired source =>
    isMapped identityFields sourceElementId elementId ∧ (sourceRequired = false → required = false) ∧
      StoresType identityFields elementId sourceElementId column source
  | .map keyId key valueId required value, .map sourceKeyId sourceKey sourceValueId sourceRequired sourceValue =>
    isMapped identityFields sourceKeyId keyId ∧ StoresType identityFields keyId sourceKeyId key sourceKey ∧
      isMapped identityFields sourceValueId valueId ∧ (sourceRequired = false → required = false) ∧
        StoresType identityFields valueId sourceValueId value sourceValue
  | _, _ => False

/-- Whether every column that is nested in a struct column stores a direct child of the source struct. The source struct
can have other fields that are not mapped. -/
def StoresFields (identityFields : List IdentityField) : List Field → List Field → Prop
  | [], _ => True
  | ⟨id, _, required, type⟩ :: columns, fields =>
    (∃ field, sourceChild? identityFields fields id = some field ∧ (field.required = false → required = false) ∧
      StoresType identityFields id field.id type field.type) ∧ StoresFields identityFields columns fields

end

/-- Whether a column can store the values of a metadata column. -/
def StoresMetadataColumn (identityFields : List IdentityField) (column : Field) : Prop :=
  ∃ metadataColumn ∈ indexableMetadataColumns, isMapped identityFields metadataColumn.id column.id ∧
    metadataColumn.type.map .primitive = some column.type ∧ column.required

/-- Whether an extract schema can be used for a snapshot that has the given source table schema. Columns are matched by
ID, so their names do not matter. -/
def MatchesSource (identityFields : List IdentityField) (source extractSchema : Schema) : Prop :=
  ∀ column ∈ extractSchema.fields, match sourceField? identityFields source column.id with
    | some nested => (nested.nullable → column.required = false) ∧
        StoresType (withSubFields identityFields extractSchema) column.id nested.field.id column.type nested.field.type
    | none => StoresMetadataColumn identityFields column

mutual

/-- Whether two types have the same nested fields. The types and the optionality of the fields can differ. -/
def SameNestedFields : IcebergType → IcebergType → Prop
  | .struct a, .struct b => SameFields a b
  | .list idA _ a, .list idB _ b => idB = idA ∧ SameNestedFields a b
  | .map keyIdA keyA valueIdA _ valueA, .map keyIdB keyB valueIdB _ valueB =>
    keyIdB = keyIdA ∧ SameNestedFields keyA keyB ∧ valueIdB = valueIdA ∧ SameNestedFields valueA valueB
  | .file, .file => True
  | .primitive _, .primitive _ | .primitive _, .variant | .variant, .primitive _ | .variant, .variant => True
  | _, _ => False

/-- Whether fields are the same, except for their types and optionality: the IDs, names, order, and nesting. -/
def SameFields : List Field → List Field → Prop
  | [], [] => True
  | ⟨idA, nameA, _, a⟩ :: restA, ⟨idB, nameB, _, b⟩ :: restB =>
    idB = idA ∧ nameB = nameA ∧ SameNestedFields a b ∧ SameFields restA restB
  | _, _ => False

end

mutual

/-- Whether the type of a field in a region file can be read as its type in the schema of an extract. -/
def TypeEvolvesTo : IcebergType → IcebergType → Prop
  | .primitive old, .primitive new => IcebergType.WidensTo (.primitive old) (.primitive new)
  | .primitive .unknown, .variant => True
  | .variant, .variant => True
  | .file, .file => True
  | .struct old, .struct new => FieldsEvolveTo old new
  | .list oldId oldRequired old, .list newId newRequired new =>
    newId = oldId ∧ (newRequired = true → oldRequired = true) ∧ TypeEvolvesTo old new
  | .map oldKeyId oldKey oldValueId oldRequired oldValue, .map newKeyId newKey newValueId newRequired newValue =>
    newKeyId = oldKeyId ∧ TypeEvolvesTo oldKey newKey ∧
      newValueId = oldValueId ∧ (newRequired = true → oldRequired = true) ∧ TypeEvolvesTo oldValue newValue
  | _, _ => False

/-- Whether fields can evolve: the IDs, names, and order are the same, and a field is not made required. -/
def FieldsEvolveTo : List Field → List Field → Prop
  | [], [] => True
  | ⟨oldId, oldName, oldRequired, old⟩ :: olds, ⟨newId, newName, newRequired, new⟩ :: news =>
    newId = oldId ∧ newName = oldName ∧ (newRequired = true → oldRequired = true) ∧ TypeEvolvesTo old new ∧
      FieldsEvolveTo olds news
  | _, _ => False

end

/-- Whether an extract with the schema `new` can use region files that were written with the schema `old`. -/
def SchemaEvolvesTo (old new : Schema) : Prop := FieldsEvolveTo old.fields new.fields

/-- Whether a stats-only field can evolve to the field with the same ID in a later index metadata file. -/
structure StatsFieldEvolvesTo {Expr : Type} (old new : StatsField Expr) : Prop where
  same_type : new.type = old.type
  same_expr : new.expr = old.expr
  data_type_widens : old.dataType.WidensTo new.dataType

/-! ## Index metadata -/

/-- The state of an index for one snapshot of its source table. -/
structure Extract where
  extractId : Int
  sourceTableSnapshotId : Int
  extractSchemaId : Nat
  timestampMs : Int
  trackingFile : Location
  trackingFileSizeInBytes : Nat
  properties : Properties
  keyId : Option String
  deriving Repr, DecidableEq

structure MetadataLogEntry where
  metadataFile : Location
  timestampMs : Int
  deriving Repr, DecidableEq

structure IndexMetadata (Expr : Type) where
  formatVersion : Nat
  indexUuid : String
  tableUuid : String
  location : Location
  lastUpdatedMs : Int
  indexType : String
  identityFields : List IdentityField
  schemas : List Schema
  statsFields : List (StatsField Expr)
  /-- IDs of extract schema fields or stats-only fields. -/
  orderingKey : List FieldId
  properties : Properties
  extracts : List Extract
  metadataLog : List MetadataLogEntry
  encryptionKeys : List EncryptionKey

namespace IndexMetadata

variable {Expr : Type}

def schema? (metadata : IndexMetadata Expr) (id : Nat) : Option Schema :=
  metadata.schemas.find? (·.schemaId == id)

def statsField? (metadata : IndexMetadata Expr) (id : FieldId) : Option (StatsField Expr) :=
  metadata.statsFields.find? (·.fieldId == id)

/-- The extracts that index a source table snapshot. An engine may use any of them. -/
def extractsFor (metadata : IndexMetadata Expr) (snapshotId : Int) : List Extract :=
  metadata.extracts.filter (·.sourceTableSnapshotId == snapshotId)

/-- The location of the tracking file of an extract. -/
def trackingLocation (metadata : IndexMetadata Expr) (extract : Extract) : Location :=
  resolve metadata.location extract.trackingFile

variable [ExpressionLanguage Expr]

/-- The type of an extract schema field or stats-only field under an extract schema. -/
def fieldType? (metadata : IndexMetadata Expr) (schema : Schema) (id : FieldId) : Option IcebergType :=
  match metadata.statsField? id with
  | some field => ExpressionLanguage.resultType schema field.expr
  | none => (schema.singleValuedField? id).map (·.type)

/-- The type of the bounds of a field in `content_stats`. For a stats-only field this is `data-type`, which can be wider
than the result type of the expression. -/
def statsType? (metadata : IndexMetadata Expr) (schema : Schema) (id : FieldId) : Option IcebergType :=
  match metadata.statsField? id with
  | some field => some field.dataType
  | none => (schema.singleValuedField? id).map (·.type)

/-- The field IDs and types of the `max_ordering_key` struct under an extract schema. All fields are optional. -/
def maxOrderingKeyFields? (metadata : IndexMetadata Expr) (schema : Schema) :
    Option (List (FieldId × IcebergType)) :=
  metadata.orderingKey.zipIdx.mapM fun (id, i) => (metadata.fieldType? schema id).map fun type => (1000 + i, type)

/-- The rules that an index metadata file must follow. -/
structure WellFormed (metadata : IndexMetadata Expr) : Prop where
  format_version : metadata.formatVersion = 1
  location_absolute : isAbsolute metadata.location
  index_type : ∃ type : IndexType, metadata.indexType = type.name

  -- Identity fields
  source_ids_unique : (metadata.identityFields.map (·.sourceId)).Nodup
  identity_field_ids_unique : (metadata.identityFields.map (·.fieldId)).Nodup
  source_ids_indexable : ∀ identity ∈ metadata.identityFields,
    identity.sourceId ≤ maxFieldId ∨ ∃ column ∈ indexableMetadataColumns, column.id = identity.sourceId

  -- Extract schemas
  schema_ids_unique : (metadata.schemas.map (·.schemaId)).Nodup
  schemas_well_formed : ∀ schema ∈ metadata.schemas, schema.WellFormed
  /-- The order of the schemas has no meaning. Whether an extract can use a region file that was written with another
  schema is checked for each region file, see `Region.Valid`. -/
  schemas_have_same_fields : metadata.schemas.Pairwise fun a b => SameFields a.fields b.fields
  /-- Every field is an identity column, including nested fields and the sub-fields of a `file`. -/
  columns_are_identity_columns : ∀ schema ∈ metadata.schemas,
    (schema.allFields.map (·.field.id)).Perm ((withSubFields metadata.identityFields schema).map (·.fieldId))

  -- Stats-only fields
  stats_field_ids_unique : (metadata.statsFields.map (·.fieldId)).Nodup
  stats_field_ids_not_reserved : ∀ field ∈ metadata.statsFields, field.fieldId ≤ maxFieldId
  stats_field_ids_not_in_schemas : ∀ field ∈ metadata.statsFields, ∀ schema ∈ metadata.schemas,
    field.fieldId ∉ schema.allFields.map (·.field.id)
  stats_type : ∀ field ∈ metadata.statsFields, field.type = .exprValue
  stats_data_type : ∀ field ∈ metadata.statsFields,
    field.dataType = .variant ∨ ∃ type, field.dataType = .primitive type
  stats_result_type_widens_to_data_type : ∀ field ∈ metadata.statsFields, ∀ schema ∈ metadata.schemas,
    ∃ type, ExpressionLanguage.resultType schema field.expr = some type ∧ type.WidensTo field.dataType
  stats_expr_pure : ∀ field ∈ metadata.statsFields, ExpressionLanguage.Pure field.expr
  stats_expr_references : ∀ field ∈ metadata.statsFields, ∀ reference ∈ ExpressionLanguage.references field.expr,
    ∃ id, reference = .id id ∧ ∀ schema ∈ metadata.schemas, (schema.singleValuedField? id).isSome

  -- Ordering key
  ordering_key_nonempty : metadata.orderingKey ≠ []
  ordering_key_primitive : ∀ id ∈ metadata.orderingKey, ∀ schema ∈ metadata.schemas,
    ∃ type, metadata.fieldType? schema id = some (.primitive type) ∧ type.isOrdered

  -- Extracts
  extract_ids_unique : (metadata.extracts.map (·.extractId)).Nodup
  extract_schema_exists : ∀ extract ∈ metadata.extracts,
    extract.extractSchemaId ∈ metadata.schemas.map (·.schemaId)
  extract_key_exists : ∀ extract ∈ metadata.extracts, ∀ keyId ∈ extract.keyId,
    keyId ∈ metadata.encryptionKeys.map (·.keyId)

end IndexMetadata

/-! ## Index data -/

/-- The values of the top-level extract schema fields for one source row, in schema order. -/
abbrev IndexEntry := List Value

/-- The values of the `ordering-key` fields for one source row, in `ordering-key` order. -/
abbrev OrderingKey := List Value

inductive FileFormat where
  | parquet
  | avro
  | orc
  deriving Repr, DecidableEq

/-- Describes one region file of an extract. The comments give the field IDs. -/
structure TrackingFileEntry where
  /-- 100 -/
  filePath : Location
  /-- 101 -/
  fileFormat : FileFormat
  /-- 102 -/
  maxOrderingKey : OrderingKey
  /-- 103 -/
  recordCount : Nat
  /-- 104 -/
  fileSizeInBytes : Nat
  /-- 146 -/
  contentStats : Option (List FieldStats)
  /-- 131 -/
  keyMetadata : Option (List UInt8)

/-- The location of a region file. -/
def IndexMetadata.regionLocation {Expr : Type} (metadata : IndexMetadata Expr) (tracked : TrackingFileEntry) :
    Location :=
  resolve metadata.location tracked.filePath

structure TrackingFile where
  entries : List TrackingFileEntry
  sizeInBytes : Nat
  encrypted : Bool

structure RegionFile where
  format : FileFormat
  /-- The extract schema that the file was written with. Index metadata may no longer contain it. -/
  schema : Schema
  /-- The index entries in file order. -/
  entries : List IndexEntry
  sizeInBytes : Nat
  encrypted : Bool

inductive File (Expr : Type) where
  | metadata (metadata : IndexMetadata Expr)
  | tracking (file : TrackingFile)
  | region (file : RegionFile)

/-- The content of files by absolute location. -/
abbrev Files (Expr : Type) := Location → Option (File Expr)

def Files.metadata? {Expr : Type} (files : Files Expr) (location : Location) : Option (IndexMetadata Expr) :=
  match files location with
  | some (.metadata metadata) => some metadata
  | _ => none

def Files.tracking? {Expr : Type} (files : Files Expr) (location : Location) : Option TrackingFile :=
  match files location with
  | some (.tracking file) => some file
  | _ => none

def Files.region? {Expr : Type} (files : Files Expr) (location : Location) : Option RegionFile :=
  match files location with
  | some (.region file) => some file
  | _ => none

/-! ### Storing source values -/

mutual

/-- The value that a column stores for a value of its source field. Structs have only their mapped fields, also in lists
and maps. -/
def storedValue? (identityFields : List IdentityField) : IcebergType → IcebergType → Value → Option Value
  | .struct columns, .struct fields, .struct values =>
    (storedFields? identityFields columns (fields.zip values)).map .struct
  | .list _ _ column, .list _ _ source, .list elements =>
    (elements.mapM (storedValue? identityFields column source)).map .list
  | .map _ key _ _ value, .map _ sourceKey _ _ sourceValue, .map keys values => do
    return .map (← keys.mapM (storedValue? identityFields key sourceKey))
      (← values.mapM (storedValue? identityFields value sourceValue))
  | _, _, v => some v

/-- The values that nested columns store for the fields of a source struct with their values. Each column finds its
source field by ID. -/
def storedFields? (identityFields : List IdentityField) : List Field → List (Field × Value) → Option (List Value)
  | [], _ => some []
  | ⟨id, _, _, type⟩ :: columns, fields => do
    let child ← fields.find? fun child => isMapped identityFields child.1.id id
    return (← storedValue? identityFields type child.1.type child.2) :: (← storedFields? identityFields columns fields)

end

/-! ### Ordering -/

/-- Compares ordering keys by the first field, using the next field only if the preceding values are equal. -/
def compareKeys : OrderingKey → OrderingKey → Option Ordering
  | [], [] => some .eq
  | a :: as, b :: bs =>
    match a.order? b with
    | some .eq => compareKeys as bs
    | result => result
  | _, _ => none

def keyLT (a b : OrderingKey) : Bool := compareKeys a b == some .lt

def keyLE (a b : OrderingKey) : Bool := keyLT a b || compareKeys a b == some .eq

section

variable {Expr : Type} [ExpressionLanguage Expr]

/-- The value of an extract schema field or stats-only field for an index entry. -/
def fieldValue? (context : Context Expr) (metadata : IndexMetadata Expr) (schema : Schema) (entry : IndexEntry)
    (id : FieldId) : Option Value :=
  match metadata.statsField? id with
  | some field => ExpressionLanguage.evaluate context schema field.expr fun id => fieldValueOf id schema.fields entry
  | none => fieldValueOf id schema.fields entry

/-- The value of a field under the schema that an index entry was written with, promoted to its type under `schema`. -/
def promotedFieldValue? (context : Context Expr) (metadata : IndexMetadata Expr) (written schema : Schema)
    (entry : IndexEntry) (id : FieldId) : Option Value := do
  let source ← metadata.fieldType? written id
  let target ← metadata.fieldType? schema id
  source.promote target (← fieldValue? context metadata written entry id)

/-- The value of a field for an index entry, converted to the type of the bounds in `content_stats`. The result is
`none` if there is no value, or if it is out of the range of the type. -/
def statsValue? (context : Context Expr) (metadata : IndexMetadata Expr) (schema : Schema) (type : IcebergType)
    (id : FieldId) (entry : IndexEntry) : Option Value := do
  let source ← metadata.fieldType? schema id
  source.promote type (← fieldValue? context metadata schema entry id)

/-- The ordering key of an index entry. -/
def orderingKey? (context : Context Expr) (metadata : IndexMetadata Expr) (schema : Schema) (entry : IndexEntry) :
    Option OrderingKey :=
  metadata.orderingKey.mapM (fieldValue? context metadata schema entry)

/-- The index entry of a source row. Identity columns store the values of their source fields as is. -/
def indexEntry? (metadata : IndexMetadata Expr) (source schema : Schema) (row : Row) : Option IndexEntry :=
  schema.fields.mapM fun column =>
    match sourceField? metadata.identityFields source column.id with
    | some nested =>
      storedValue? (withSubFields metadata.identityFields schema) column.type nested.field.type (row nested.field.id)
    | none => (metadata.identityFields.find? (·.fieldId == column.id)).map fun identity => row identity.sourceId

/-- The index entries of all live rows of a snapshot. -/
def indexEntries? (table : Table) (metadata : IndexMetadata Expr) (schema : Schema) (snapshot : Snapshot) :
    Option (List IndexEntry) := do
  let source ← table.schemaOf? snapshot
  snapshot.liveRows.mapM (indexEntry? metadata source schema)

/-! ### Reading an extract -/

/-- A region file as it is read through an extract. -/
structure Region where
  tracked : TrackingFileEntry
  file : RegionFile
  /-- The index entries, read with the schema of the extract. -/
  entries : List IndexEntry
  /-- The ordering key of each index entry. -/
  keys : List OrderingKey

/-- An extract with the content of all its files. -/
structure ExtractData where
  schema : Schema
  tracking : TrackingFile
  regions : List Region

def readRegion (context : Context Expr) (metadata : IndexMetadata Expr) (files : Files Expr) (schema : Schema)
    (tracked : TrackingFileEntry) : Option Region := do
  let file ← files.region? (metadata.regionLocation tracked)
  let entries ← file.entries.mapM (promoteFields file.schema.fields schema.fields)
  let keys ← entries.mapM (orderingKey? context metadata schema)
  return { tracked, file, entries, keys }

def readExtract (context : Context Expr) (metadata : IndexMetadata Expr) (files : Files Expr) (extract : Extract) :
    Option ExtractData := do
  let schema ← metadata.schema? extract.extractSchemaId
  let tracking ← files.tracking? (metadata.trackingLocation extract)
  let regions ← tracking.entries.mapM (readRegion context metadata files schema)
  return { schema, tracking, regions }

/-! ### Rules for index data -/

/-- The rules that a region file and its tracking file entry must follow. -/
structure Region.Valid (context : Context Expr) (metadata : IndexMetadata Expr) (schema : Schema) (region : Region) :
    Prop where
  file_format : region.tracked.fileFormat = region.file.format
  record_count : region.tracked.recordCount = region.file.entries.length
  file_size : region.tracked.fileSizeInBytes = region.file.sizeInBytes
  /-- An extract can use a region file that was written with another extract schema, if the only changes are promoted
  types and fields that became optional. -/
  schema_evolves : SchemaEvolvesTo region.file.schema schema
  /-- An extract must not use a region file if promotion changes the values of a stats-only field in `ordering-key`.
  For other stats-only fields, `stats_describe_entries` rejects earlier stats that do not match the changed values. -/
  ordering_key_values_unchanged : ∀ field ∈ metadata.statsFields, field.fieldId ∈ metadata.orderingKey →
    ∀ pair ∈ region.file.entries.zip region.entries,
      promotedFieldValue? context metadata region.file.schema schema pair.1 field.fieldId =
        fieldValue? context metadata schema pair.2 field.fieldId
  /-- The file is written with its own extract schema. -/
  file_entries_conform : ∀ entry ∈ region.file.entries, fieldsAdmit region.file.schema.fields entry
  entries_conform : ∀ entry ∈ region.entries, fieldsAdmit schema.fields entry
  entries_ordered : region.keys.Pairwise fun a b => keyLE a b
  /-- The maximum is exact. A region file is never empty, because this key must exist. -/
  max_ordering_key : region.keys.getLast? = some region.tracked.maxOrderingKey
  stats_unique : ∀ stats ∈ region.tracked.contentStats, (stats.map (·.fieldId)).Nodup
  stats_fields_exist : ∀ stats ∈ region.tracked.contentStats, ∀ field ∈ stats, canStoreStats field.fieldId ∧
    (field.fieldId ∈ schema.allFields.map (·.field.id) ∨ field.fieldId ∈ metadata.statsFields.map (·.fieldId))
  /-- The `data-type` of a stats-only field can be promoted after the tracking file was written. -/
  stats_type : ∀ stats ∈ region.tracked.contentStats, ∀ field ∈ stats,
    ∀ type ∈ metadata.statsType? schema field.fieldId, field.type.WidensTo type
  /-- A stats-only field has no statistics if its expression has no result for an index entry, or if the result cannot
  be converted to `data-type`. -/
  stats_have_values : ∀ stats ∈ region.tracked.contentStats, ∀ field ∈ stats,
    (metadata.fieldType? schema field.fieldId).isSome → ∀ entry ∈ region.entries,
      (statsValue? context metadata schema field.type field.fieldId entry).isSome
  /-- Statistics of fields nested in a list or map are not checked. -/
  stats_describe_entries : ∀ stats ∈ region.tracked.contentStats, ∀ field ∈ stats,
    ∀ values ∈ region.entries.mapM (statsValue? context metadata schema field.type field.fieldId),
      field.Describes values

/-- The rules that the files of an extract must follow, independent of the source table. -/
structure ExtractData.Valid (context : Context Expr) (metadata : IndexMetadata Expr) (extract : Extract)
    (data : ExtractData) : Prop where
  tracking_file_size : extract.trackingFileSizeInBytes = data.tracking.sizeInBytes
  regions_valid : ∀ region ∈ data.regions, region.Valid context metadata data.schema
  tracking_entries_ordered : data.tracking.entries.Pairwise fun a b => keyLT a.maxOrderingKey b.maxOrderingKey
  /-- Ranges do not overlap, and all index entries that share an ordering key are in the same region file. -/
  regions_disjoint : data.regions.Pairwise fun a b => ∀ key ∈ b.keys, keyLT a.tracked.maxOrderingKey key

/-- The rules that relate an extract to the source table snapshot that it indexes. -/
structure ExtractData.Indexes (table : Table) (metadata : IndexMetadata Expr) (extract : Extract)
    (snapshot : Snapshot) (data : ExtractData) : Prop where
  snapshot_id : snapshot.snapshotId = extract.sourceTableSnapshotId
  schema_matches_source : ∃ source, table.schemaOf? snapshot = some source ∧
    MatchesSource metadata.identityFields source data.schema
  /-- A snapshot cannot be indexed if a metadata column that is a source field is null, such as `_row_id` in a snapshot
  that was created before the table was upgraded to v3. -/
  metadata_columns_not_null : ∀ identity ∈ metadata.identityFields, maxFieldId < identity.sourceId →
    ∀ row ∈ snapshot.liveRows, (row identity.sourceId).isNull = false
  /-- The extract indexes exactly the live rows of the snapshot. -/
  complete : ∃ expected, indexEntries? table metadata data.schema snapshot = some expected ∧
    (data.regions.flatMap (·.entries)).Perm expected
  tracking_file_encrypted : snapshot.keyId.isSome → extract.keyId.isSome ∧ data.tracking.encrypted
  region_files_encrypted : snapshot.keyId.isSome → ∀ region ∈ data.regions,
    region.tracked.keyMetadata.isSome ∧ region.file.encrypted

/-- Whether an extract can be read and follows all rules that do not depend on the source table. -/
def Extract.Readable (context : Context Expr) (metadata : IndexMetadata Expr) (files : Files Expr)
    (extract : Extract) : Prop :=
  ∃ data, readExtract context metadata files extract = some data ∧ data.Valid context metadata extract

/-- Whether an extract is a correct index of a snapshot. -/
def Extract.Correct (context : Context Expr) (table : Table) (metadata : IndexMetadata Expr) (files : Files Expr)
    (snapshot : Snapshot) (extract : Extract) : Prop :=
  ∃ data, readExtract context metadata files extract = some data ∧ data.Valid context metadata extract ∧
    data.Indexes table metadata extract snapshot

end

/-! ## Metadata log -/

def previousVersionsMaxProperty : String := "write.metadata.previous-versions-max"

def deleteAfterCommitProperty : String := "write.metadata.delete-after-commit.enabled"

namespace IndexMetadata

variable {Expr : Type}

/-- The number of metadata log entries to retain, or `none` if the property is not set. -/
def previousVersionsMax? (metadata : IndexMetadata Expr) : Option Nat :=
  (metadata.properties.lookup previousVersionsMaxProperty).bind String.toNat?

/-- The metadata log entry of an index metadata file. -/
def logEntry (metadata : IndexMetadata Expr) (location : Location) : MetadataLogEntry :=
  { metadataFile := location, timestampMs := metadata.lastUpdatedMs }

/-- The metadata log that a commit should write when it replaces the metadata file at `location`. -/
def nextMetadataLog (replaced : IndexMetadata Expr) (location : Location) (max : Option Nat) : List MetadataLogEntry :=
  let log := replaced.metadataLog ++ [replaced.logEntry location]
  match max with
  | some max => log.drop (log.length - max)
  | none => log

/-- The metadata files that a commit deletes after it dropped them from the metadata log. -/
def metadataFilesToDelete (old new : IndexMetadata Expr) (location : Location) : List Location :=
  if new.properties.lookup deleteAfterCommitProperty = some "true" then
    ((old.metadataLog ++ [old.logEntry location]).filter (!new.metadataLog.contains ·)).map (·.metadataFile)
  else
    []

end IndexMetadata

/-! ## Commits and concurrency -/

/-- The rules for replacing the index metadata file at `location` with a new one. -/
structure ValidUpdate {Expr : Type} (old new : IndexMetadata Expr) (location : Location) : Prop where
  -- The index definition is fixed. The order of `identity-fields` and `stats-fields` is not part of it, because their
  -- entries are found by ID
  same_index_uuid : new.indexUuid = old.indexUuid
  same_table_uuid : new.tableUuid = old.tableUuid
  same_index_type : new.indexType = old.indexType
  same_identity_fields : new.identityFields.Perm old.identityFields
  same_ordering_key : new.orderingKey = old.orderingKey
  same_stats_field_ids : (new.statsFields.map (·.fieldId)).Perm (old.statsFields.map (·.fieldId))
  stats_fields_evolve : ∀ field ∈ old.statsFields, ∀ evolved ∈ new.statsFields, evolved.fieldId = field.fieldId →
    StatsFieldEvolvesTo field evolved

  -- Extract schemas can be added with the same fields, and can be removed when no extract references them
  same_schema_fields : ∀ schema ∈ old.schemas, ∀ other ∈ new.schemas, SameFields schema.fields other.fields
  referenced_schemas_kept : ∀ schema ∈ old.schemas,
    (∃ extract ∈ new.extracts, extract.extractSchemaId = schema.schemaId) → schema ∈ new.schemas

  /-- An extract is immutable. -/
  extracts_unchanged : ∀ extract ∈ new.extracts, ∀ previous ∈ old.extracts,
    extract.extractId = previous.extractId → extract = previous

  /-- Only the oldest entries are dropped. A commit should append an entry for the metadata file it replaces. -/
  metadata_log : new.metadataLog <:+ old.metadataLog ++ [old.logEntry location] ∨
    new.metadataLog <:+ old.metadataLog
  metadata_log_limited : ∀ max ∈ new.previousVersionsMax?, new.metadataLog.length ≤ max

/-- Whether an extract has the same files with both index metadata files. Relative locations can resolve to other files
if the index `location` changes. -/
def Extract.ResolvesToSameFiles {Expr : Type} (extract : Extract) (old new : IndexMetadata Expr) (files : Files Expr) :
    Prop :=
  files.tracking? (new.trackingLocation extract) = files.tracking? (old.trackingLocation extract) ∧
    ∀ tracking ∈ files.tracking? (old.trackingLocation extract), ∀ tracked ∈ tracking.entries,
      files.region? (new.regionLocation tracked) = files.region? (old.regionLocation tracked)

/-- The state of one index: the catalog's pointer to the current metadata file, and the files in storage.

`written`, `committed`, and `extractIds` are history that no implementation stores. They express that names and IDs are
not reused over the lifetime of the index. -/
structure IndexState (Expr : Type) where
  /-- The location of the current index metadata file, or `none` if the index does not exist. -/
  current : Option Location
  files : Files Expr
  /-- The locations of all files that were ever written. -/
  written : List Location
  /-- The locations of all metadata files that were ever current. -/
  committed : List Location
  /-- The IDs of all extracts that were ever in the current index metadata. -/
  extractIds : List Int

namespace IndexState

variable {Expr : Type}

/-- The state of an index before it is created. -/
def initial : IndexState Expr :=
  { current := none, files := fun _ => none, written := [], committed := [], extractIds := [] }

def currentMetadata? (state : IndexState Expr) : Option (IndexMetadata Expr) :=
  state.current.bind state.files.metadata?

def write (state : IndexState Expr) (location : Location) (file : File Expr) : IndexState Expr :=
  { state with
    files := fun l => if l = location then some file else state.files l
    written := location :: state.written }

def delete (state : IndexState Expr) (location : Location) : IndexState Expr :=
  { state with files := fun l => if l = location then none else state.files l }

/-- The atomic swap. It is rejected with `none` unless the current metadata file is the one the writer started from. -/
def swap (state : IndexState Expr) (base : Option Location) (next : Location) : Option (IndexState Expr) :=
  if state.current = base then
    some { state with current := some next, committed := next :: state.committed }
  else
    none

/-- Whether a file is needed by the current index metadata. The `extracts` list is the only root for index data. -/
def Referenced (state : IndexState Expr) (location : Location) : Prop :=
  state.current = some location ∨
    ∃ metadata ∈ state.currentMetadata?, ∃ extract ∈ metadata.extracts,
      location = metadata.trackingLocation extract ∨
        ∃ tracking ∈ state.files.tracking? (metadata.trackingLocation extract),
          ∃ entry ∈ tracking.entries, location = metadata.regionLocation entry

variable [ExpressionLanguage Expr]

/-- The rules for an extract that a commit adds. `oldSchemas` are the extract schemas before the commit. -/
structure ValidNewExtract (context : Context Expr) (history : List Table) (state : IndexState Expr)
    (oldSchemas : List Schema) (metadata : IndexMetadata Expr) (extract : Extract) : Prop where
  /-- The snapshot can expire before the commit, because the index is committed independently of its source table. -/
  correct : ∃ table ∈ history, ∃ snapshot ∈ table.snapshots,
    extract.Correct context table metadata state.files snapshot
  /-- An extract schema is added only if no existing one matches the source table schema. -/
  schema_reused : extract.extractSchemaId ∉ oldSchemas.map (·.schemaId) →
    ∀ table ∈ history, ∀ snapshot ∈ table.snapshots, snapshot.snapshotId = extract.sourceTableSnapshotId →
      ∀ source ∈ table.schemaOf? snapshot, ∀ schema ∈ oldSchemas,
        ¬ MatchesSource metadata.identityFields source schema

/-- The rules for the metadata file at `next` when a commit replaces `base` with it. `history` are the versions of the
source table until the commit. -/
structure ValidCommit (context : Context Expr) (history : List Table) (state : IndexState Expr) (base : Option Location)
    (next : Location) (new : IndexMetadata Expr) : Prop where
  written : state.files.metadata? next = some new
  never_committed : next ∉ state.committed
  well_formed : new.WellFormed
  indexes_table : ∀ table ∈ history, new.tableUuid = table.tableUuid
  extracts_readable : ∀ extract ∈ new.extracts, extract.Readable context new state.files
  extract_ids_not_reused : ∀ extract ∈ new.extracts, extract.extractId ∈ state.extractIds →
    ∃ old ∈ state.currentMetadata?, extract ∈ old.extracts
  create : base = none → new.metadataLog = [] ∧
    ∀ extract ∈ new.extracts, ValidNewExtract context history state [] new extract
  update : ∀ location, base = some location → ∃ old, state.files.metadata? location = some old ∧
    ValidUpdate old new location ∧
    (∀ extract ∈ new.extracts, extract ∉ old.extracts → ValidNewExtract context history state old.schemas new extract) ∧
    ∀ extract ∈ new.extracts, extract ∈ old.extracts → extract.ResolvesToSameFiles old new state.files

/-- The transitions of an index. A rejected commit is not a transition, because it changes nothing. -/
inductive Step (history : List Table) : IndexState Expr → IndexState Expr → Prop where
  /-- Files are immutable and have unique names, so a location is written at most once. -/
  | write (state : IndexState Expr) (location : Location) (file : File Expr)
      (unique : location ∉ state.written) :
      Step history state (state.write location file)
  /-- Swaps the metadata file, if no other commit replaced `base` since the writer read it. Each writer evaluates
  expressions in its own context. -/
  | commit (context : Context Expr) (state state' : IndexState Expr) (base : Option Location) (next : Location)
      (new : IndexMetadata Expr)
      (valid : ValidCommit context history state base next new)
      (swapped : state.swap base next = some state') :
      Step history state { state' with extractIds := new.extracts.map (·.extractId) ++ state.extractIds }
  /-- Deletes a file that no extract of the current index metadata references. -/
  | delete (state : IndexState Expr) (location : Location)
      (unreferenced : ¬ state.Referenced location) :
      Step history state (state.delete location)

/-- The state invariant: current metadata is well-formed, and every extract is a correct index of its snapshot.

An extract of a snapshot that is no longer in the table must still be readable. -/
def Valid (context : Context Expr) (table : Table) (state : IndexState Expr) : Prop :=
  ∀ location, state.current = some location → ∃ metadata, state.files.metadata? location = some metadata ∧
    metadata.WellFormed ∧
    metadata.tableUuid = table.tableUuid ∧
    ∀ extract ∈ metadata.extracts, extract.Readable context metadata state.files ∧
      ∀ snapshot ∈ table.snapshots, snapshot.snapshotId = extract.sourceTableSnapshotId →
        extract.Correct context table metadata state.files snapshot

end IndexState

/-! ## The source table -/

/-- An index and its source table.

`history` is not stored by any implementation. It expresses that snapshot IDs are not reused, and that an extract can be
for a snapshot that is no longer in the table. -/
structure System (Expr : Type) where
  table : Table
  /-- All versions of the table so far, including the current one. -/
  history : List Table
  index : IndexState Expr

namespace System

variable {Expr : Type}

/-- A table that has no index yet. -/
def initial (table : Table) : System Expr :=
  { table, history := [table], index := .initial }

/-- The IDs of all snapshots that were ever in the table. -/
def snapshotIds (system : System Expr) : List Int :=
  system.history.flatMap fun table => table.snapshots.map (·.snapshotId)

/-- The rules for a change of the source table. Snapshots can be added and can expire, but do not change. -/
structure ValidTableChange (system : System Expr) (new : Table) : Prop where
  same_table_uuid : new.tableUuid = system.table.tableUuid
  snapshot_ids_unique : (new.snapshots.map (·.snapshotId)).Nodup
  snapshots_unchanged : ∀ snapshot ∈ new.snapshots,
    (snapshot ∈ system.table.snapshots ∧ new.schemaOf? snapshot = system.table.schemaOf? snapshot) ∨
      snapshot.snapshotId ∉ system.snapshotIds

variable [ExpressionLanguage Expr]

/-- The index and its source table change independently of each other. -/
inductive Step : System Expr → System Expr → Prop where
  | index (system : System Expr) (index : IndexState Expr)
      (step : IndexState.Step system.history system.index index) :
      Step system { system with index }
  | table (system : System Expr) (table : Table) (valid : system.ValidTableChange table) :
      Step system { system with table, history := table :: system.history }

/-- The states that can be reached from a table that has no index yet. -/
inductive Reachable : System Expr → Prop where
  | initial (table : Table) (snapshot_ids_unique : (table.snapshots.map (·.snapshotId)).Nodup) :
      Reachable (initial table)
  | step {system system' : System Expr} : Reachable system → Step system system' → Reachable system'

/-- Any number of steps. -/
inductive Steps (system : System Expr) : System Expr → Prop where
  | refl : Steps system system
  | step {system' system'' : System Expr} : Steps system system' → Step system' system'' → Steps system system''

end System

end Index

end Iceberg
