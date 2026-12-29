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

import Iceberg.Table.Types

/-!
# Expressions Specification

A partial model of `expressions-spec.md`, as far as other specifications refer to it:

* The rules for comparing values in filters.
* Value expressions, as the interface `ExpressionLanguage`, and what it means that an expression is pure.
-/

namespace Iceberg

/-! ## Comparisons -/

/-- Unsigned byte-wise comparison. -/
def compareBytes : List UInt8 → List UInt8 → Ordering
  | [], [] => .eq
  | [], _ :: _ => .lt
  | _ :: _, [] => .gt
  | a :: as, b :: bs => (compareOfLessAndEq a b).then (compareBytes as bs)

/-- The numeric position of a value that is not NaN. Both zeros have the same position. -/
def FloatValue.number? : FloatValue → Option (Int × Rat)
  | .nan _ => none
  | .infinity true => some (-1, 0)
  | .infinity false => some (1, 0)
  | .negativeZero => some (0, 0)
  | .finite value => some (0, value)

/-- Lexicographic comparison of numeric positions. -/
def compareNumbers (a b : Int × Rat) : Ordering :=
  (compareOfLessAndEq a.1 b.1).then (compareOfLessAndEq a.2 b.2)

/-- Compares floating point values in filters. NaN is equal to NaN, but has no order with other values. -/
def FloatValue.compare? (a b : FloatValue) : Option Ordering :=
  match a.number?, b.number? with
  | some a, some b => some (compareNumbers a b)
  | none, none => some .eq
  | _, _ => none

/-- Compares two non-null values of the same type, as filters do. The result is `none` if no order is defined.

Sorting orders floating point values differently, see `Value.sortOrder?`. -/
def Value.compare? : Value → Value → Option Ordering
  | .boolean a, .boolean b => some (compareOfLessAndEq a.toNat b.toNat)
  | .integral a, .integral b => some (compareOfLessAndEq a b)
  | .floating a, .floating b => a.compare? b
  | .string a, .string b => some (compareBytes a.toUTF8.data.toList b.toUTF8.data.toList)
  | .bytes a, .bytes b => some (compareBytes a b)
  | _, _ => none

/-! ## Value expressions -/

inductive Reference where
  | id (id : FieldId)
  | name (name : String)

/-- The properties of value expressions that other specifications depend on. -/
class ExpressionLanguage (Expr : Type) where
  /-- Everything that an evaluation can depend on other than its input values: the engine, the versions of functions,
  internal state, and hidden inputs such as the current time. -/
  Context : Type
  references : Expr → List Reference
  /-- The result type of the expression bound to a schema, or `none` if binding fails. -/
  resultType : Schema → Expr → Option IcebergType
  /-- The result of the expression bound to a schema, for the given field values. -/
  evaluate : Context → Schema → Expr → (FieldId → Option Value) → Option Value

/-- Whether the result of an expression depends only on the values of the fields that it references.

The result type must not depend on the context either. This needs no condition, because `resultType` has no context. -/
def ExpressionLanguage.Pure {Expr : Type} [ExpressionLanguage Expr] (expr : Expr) : Prop :=
  ∀ (context context' : Context Expr) (schema : Schema) (values values' : FieldId → Option Value),
    (∀ id, .id id ∈ references expr → values id = values' id) →
      evaluate context schema expr values = evaluate context' schema expr values'

/-- An expression produces values of its result type. A result can be null. -/
class LawfulExpressionLanguage (Expr : Type) [ExpressionLanguage Expr] : Prop where
  evaluate_admits (context : ExpressionLanguage.Context Expr) (schema : Schema) (expr : Expr)
    (values : FieldId → Option Value) (type : IcebergType) (v : Value) :
    ExpressionLanguage.resultType schema expr = some type →
      ExpressionLanguage.evaluate context schema expr values = some v → type.admits false v

end Iceberg
