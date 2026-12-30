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

/-!
# Table Specification: Types and Schemas

A partial model of `spec.md`. It covers paths in metadata, schemas and data types, metadata columns, values, and type
promotion, as far as other specifications refer to them.

Not modeled:

* Whether a floating point value is representable as `float` or `double`.
* Schema docs, default values, and identifier fields.
-/

namespace Iceberg

abbrev FieldId := Nat

abbrev Location := String

abbrev Properties := List (String × String)

/-! ## Locations -/

/-- Whether a location starts with a URI scheme, as defined by RFC 3986 section 3.1. -/
def isAbsolute (location : Location) : Bool :=
  match location.toList.span (· != ':') with
  | (first :: rest, _ :: _) =>
    first.isAlpha && rest.all fun c => c.isAlphanum || c == '+' || c == '-' || c == '.'
  | _ => false

/-- Resolves a location against a base location. -/
def resolve (base location : Location) : Location :=
  if isAbsolute location then location else base ++ "/" ++ location

/-! ## Types and schemas -/

inductive PrimitiveType where
  | unknown
  | boolean
  | int
  | long
  | float
  | double
  | decimal (precision scale : Nat)
  | date
  | time
  | timestamp
  | timestamptz
  | timestampNs
  | timestamptzNs
  | string
  | uuid
  | fixed (length : Nat)
  | binary
  | geometry (crs : String)
  | geography (crs : String) (algorithm : String)
  deriving Repr, DecidableEq

mutual

inductive IcebergType where
  | primitive (type : PrimitiveType)
  | variant
  /-- The sub-fields are not part of the schema, see `fileFields`. -/
  | file
  | struct (fields : List Field)
  | list (elementId : FieldId) (elementRequired : Bool) (element : IcebergType)
  | map (keyId : FieldId) (key : IcebergType) (valueId : FieldId) (valueRequired : Bool) (value : IcebergType)

structure Field where
  id : FieldId
  name : String
  required : Bool
  type : IcebergType

end

structure Schema where
  schemaId : Nat
  fields : List Field

/-- The names and types of the sub-fields of a `file`, in the order of their ID offsets. Every sub-field can be null. -/
def fileSubFields : List (String × PrimitiveType) := [
  ("uri", .string), ("offset", .long), ("size", .long), ("content_type", .string), ("checksum", .string),
  ("inline", .binary)]

/-- Assigns consecutive field IDs after `id` to sub-fields. -/
def assignSubFieldIds (id : FieldId) : List (String × PrimitiveType) → List Field
  | [] => []
  | (name, type) :: rest => ⟨id + 1, name, false, .primitive type⟩ :: assignSubFieldIds (id + 1) rest

/-- The sub-fields of the `file` field with an ID. Their IDs are assigned by offset from the ID of the field. -/
def fileFields (id : FieldId) : List Field := assignSubFieldIds id fileSubFields

/-- A field at any nesting level of a schema. List elements, map keys, map values, and the sub-fields of a `file` are
fields. -/
structure NestedField where
  field : Field
  /-- Whether the field is not nested in a list or map, so that it has one value per row. -/
  singleValued : Bool
  /-- Whether the field or a field that contains it is optional, so that its value can be null. -/
  nullable : Bool

mutual

/-- The fields that are nested in a type. `fieldId` is the ID of the field that has the type. -/
def IcebergType.nestedFields (fieldId : FieldId) (singleValued nullable : Bool) : IcebergType → List NestedField
  | .primitive _ => []
  | .variant => []
  | .file => (fileFields fieldId).map fun field => ⟨field, singleValued, true⟩
  | .struct fields => structFields singleValued nullable fields
  | .list id required element =>
    ⟨⟨id, "element", required, element⟩, false, nullable || !required⟩
      :: element.nestedFields id false (nullable || !required)
  | .map keyId key valueId required value =>
    ⟨⟨keyId, "key", true, key⟩, false, nullable⟩ :: key.nestedFields keyId false nullable
      ++ ⟨⟨valueId, "value", required, value⟩, false, nullable || !required⟩
      :: value.nestedFields valueId false (nullable || !required)

def structFields (singleValued nullable : Bool) : List Field → List NestedField
  | [] => []
  | ⟨id, name, required, type⟩ :: rest =>
    ⟨⟨id, name, required, type⟩, singleValued, nullable || !required⟩
      :: type.nestedFields id singleValued (nullable || !required)
      ++ structFields singleValued nullable rest

end

/-- All fields of a schema, depth first. -/
def Schema.allFields (schema : Schema) : List NestedField :=
  structFields true false schema.fields

/-- Finds a field that has one value per row. -/
def Schema.singleValuedField? (schema : Schema) (id : FieldId) : Option Field :=
  (schema.allFields.find? fun f => f.singleValued && f.field.id == id).map (·.field)

/-- The largest field ID that is not reserved for metadata columns. -/
def maxFieldId : FieldId := 2147483447

def maxDecimalPrecision : Nat := 38

/-- The rules that a table schema follows. -/
structure Schema.WellFormed (schema : Schema) : Prop where
  field_ids_unique : (schema.allFields.map (·.field.id)).Nodup
  field_ids_not_reserved : ∀ f ∈ schema.allFields, f.field.id ≤ maxFieldId
  unknown_optional : ∀ f ∈ schema.allFields, f.field.type = .primitive .unknown → f.field.required = false
  decimal_precision : ∀ f ∈ schema.allFields, ∀ precision scale,
    f.field.type = .primitive (.decimal precision scale) → precision ≤ maxDecimalPrecision

/-! ## Metadata columns -/

/-- A column with a reserved field ID. The type is `none` if it depends on the table. -/
structure MetadataColumn where
  id : FieldId
  name : String
  type : Option PrimitiveType
  deriving Repr, DecidableEq

def metadataColumns : List MetadataColumn := [
  ⟨2147483646, "_file", some .string⟩,
  ⟨2147483645, "_pos", some .long⟩,
  ⟨2147483644, "_deleted", some .boolean⟩,
  ⟨2147483643, "_spec_id", some .int⟩,
  ⟨2147483642, "_partition", none⟩,
  ⟨2147483546, "file_path", some .string⟩,
  ⟨2147483545, "pos", some .long⟩,
  ⟨2147483544, "row", none⟩,
  ⟨2147483543, "_change_type", some .string⟩,
  ⟨2147483542, "_change_ordinal", some .int⟩,
  ⟨2147483541, "_commit_snapshot_id", some .long⟩,
  ⟨2147483540, "_row_id", some .long⟩,
  ⟨2147483539, "_last_updated_sequence_number", some .long⟩,
  ⟨2147483538, "_last_updated_timestamp", some .timestamptz⟩]

/-! ## Values -/

/-- A `float` or `double` value. NaN payloads are not distinguished. -/
inductive FloatValue where
  | nan (negative : Bool)
  | infinity (negative : Bool)
  | negativeZero
  /-- Any other finite value. Zero is `0.0`. -/
  | finite (value : Rat)
  deriving Repr, DecidableEq

inductive Value where
  | null
  | boolean (value : Bool)
  /-- An `int`, `long`, date, time, or timestamp in the unit of its type, or the unscaled value of a decimal. -/
  | integral (value : Int)
  | floating (value : FloatValue)
  | string (value : String)
  /-- A `uuid`, `fixed`, or `binary` value. -/
  | bytes (value : List UInt8)
  /-- An encoded `geometry`, `geography`, or `variant` value, for which no order is defined. -/
  | encoded (value : List UInt8)
  | struct (values : List Value)
  | list (elements : List Value)
  | map (keys values : List Value)
  deriving Repr

def Value.isNull : Value → Bool
  | .null => true
  | _ => false

def Value.isNaN : Value → Bool
  | .floating (.nan _) => true
  | _ => false

def fitsInt (value : Int) : Bool := -2 ^ 31 ≤ value && value < 2 ^ 31

def fitsLong (value : Int) : Bool := -2 ^ 63 ≤ value && value < 2 ^ 63

def microsPerDay : Int := 86400000000

def nanosPerDay : Int := 86400000000000

/-- Whether a non-null value belongs to a primitive type. -/
def PrimitiveType.admits : PrimitiveType → Value → Bool
  | .boolean, .boolean _ => true
  | .int, .integral v => fitsInt v
  | .date, .integral v => fitsInt v
  | .time, .integral v => 0 ≤ v && v < microsPerDay
  | .long, .integral v => fitsLong v
  | .timestamp, .integral v => fitsLong v
  | .timestamptz, .integral v => fitsLong v
  | .timestampNs, .integral v => fitsLong v
  | .timestamptzNs, .integral v => fitsLong v
  | .decimal precision _, .integral v => v.natAbs < 10 ^ precision
  | .float, .floating _ => true
  | .double, .floating _ => true
  | .string, .string _ => true
  | .uuid, .bytes v => v.length == 16
  | .fixed length, .bytes v => v.length == length
  | .binary, .bytes _ => true
  | .geometry _, .encoded _ => true
  | .geography _ _, .encoded _ => true
  | _, _ => false

/-- Whether the values of sub-fields belong to their types. -/
def subFieldsAdmit : List (String × PrimitiveType) → List Value → Bool
  | [], [] => true
  | (_, type) :: rest, v :: values => (v.isNull || type.admits v) && subFieldsAdmit rest values
  | _, _ => false

mutual

/-- Whether a value belongs to a type. `null` belongs to a type only if the type is used by an optional field. -/
def IcebergType.admits (required : Bool) : IcebergType → Value → Bool
  | _, .null => !required
  | .primitive type, v => type.admits v
  | .variant, .encoded _ => true
  | .file, .struct values => subFieldsAdmit fileSubFields values
  | .struct fields, .struct values => fieldsAdmit fields values
  | .list _ elementRequired element, .list values => values.all (element.admits elementRequired)
  | .map _ key _ valueRequired value, .map keys values =>
    keys.length == values.length && keys.all (key.admits true) && values.all (value.admits valueRequired)
  | _, _ => false

def fieldsAdmit : List Field → List Value → Bool
  | [], [] => true
  | ⟨_, _, required, type⟩ :: fields, v :: values => type.admits required v && fieldsAdmit fields values
  | _, _ => false

end

/-- The value of a sub-field. -/
def subFieldValueOf (id : FieldId) : List Field → List Value → Option Value
  | field :: fields, v :: values => if field.id = id then some v else subFieldValueOf id fields values
  | _, _ => none

mutual

/-- The value of a field that is reached from a value through structs and files only. A field of a null struct or file
is null. `fieldId` is the ID of the field that has the type. -/
def IcebergType.valueOf (id fieldId : FieldId) : IcebergType → Value → Option Value
  | .struct fields, .struct values => fieldValueOf id fields values
  | .struct fields, .null => fieldValueOf id fields (fields.map fun _ => .null)
  | .file, .struct values => subFieldValueOf id (fileFields fieldId) values
  | .file, .null => subFieldValueOf id (fileFields fieldId) ((fileFields fieldId).map fun _ => .null)
  | _, _ => none

def fieldValueOf (id : FieldId) : List Field → List Value → Option Value
  | ⟨fieldId, _, _, type⟩ :: fields, v :: values =>
    if fieldId = id then some v else (type.valueOf id fieldId v).or (fieldValueOf id fields values)
  | _, _ => none

end

/-! ## Type promotion -/

/-- Valid type promotions of the table specification, for format version 3 and later. -/
def PrimitiveType.promotesTo : PrimitiveType → IcebergType → Bool
  | .unknown, _ => true
  | .int, .primitive .long => true
  | .date, .primitive .timestamp => true
  | .date, .primitive .timestampNs => true
  | .float, .primitive .double => true
  | .decimal precision scale, .primitive (.decimal precision' scale') => precision < precision' && scale = scale'
  | _, _ => false

/-- Whether a type is the same as another type or can be promoted to it. -/
def IcebergType.WidensTo (old new : IcebergType) : Prop :=
  new = old ∨ ∃ source, old = .primitive source ∧ source.promotesTo new

/-- Promotes a non-null value. The result is `none` if the promotion is invalid or the value is out of range. -/
def PrimitiveType.promote : PrimitiveType → PrimitiveType → Value → Option Value
  | .date, .timestamp, .integral days =>
    if fitsLong (days * microsPerDay) then some (.integral (days * microsPerDay)) else none
  | .date, .timestampNs, .integral days =>
    if fitsLong (days * nanosPerDay) then some (.integral (days * nanosPerDay)) else none
  | source, target, v => if source = target || source.promotesTo (.primitive target) then some v else none

mutual

/-- Reads a value that was written with one type as another type. -/
def IcebergType.promote : IcebergType → IcebergType → Value → Option Value
  | _, _, .null => some .null
  | .primitive source, .primitive target, v => source.promote target v
  | .variant, .variant, v => some v
  | .file, .file, v => some v
  | .struct source, .struct target, .struct values => (promoteFields source target values).map .struct
  | .list _ _ source, .list _ _ target, .list values => (values.mapM (source.promote target)).map .list
  | .map _ sourceKey _ _ sourceValue, .map _ targetKey _ _ targetValue, .map keys values => do
    return .map (← keys.mapM (sourceKey.promote targetKey)) (← values.mapM (sourceValue.promote targetValue))
  | _, _, _ => none

/-- Reads struct values that were written with fields that have the same structure. -/
def promoteFields : List Field → List Field → List Value → Option (List Value)
  | [], [], [] => some []
  | ⟨_, _, _, source⟩ :: sources, ⟨_, _, _, target⟩ :: targets, v :: values => do
    return (← source.promote target v) :: (← promoteFields sources targets values)
  | _, _, _ => none

end

end Iceberg
