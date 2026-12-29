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

import Iceberg.Index.Proofs.Pruning

/-!
# Example: Range Filter on a Timestamp

An index with the ordering key `day(ts), ts`:

* The expression is order preserving: `day_order_preserving`.
* A range filter on `ts` skips region files by `max_ordering_key`: `range_skips_files`.
-/

namespace Iceberg.Index.DayRange

/-- The expression `day(ts)` for the `timestamp` field `1`. -/
inductive Expr where
  | day

instance : ExpressionLanguage Expr where
  Context := Unit
  references _ := [.id 1]
  resultType _ _ := some (.primitive .date)
  evaluate _ _ _ values := (values 1).bind fun
    | .integral micros => some (.integral (micros / microsPerDay))
    | .null => some .null
    | _ => none

theorem day_order_preserving (schema : Schema) : OrderPreserving () schema Expr.day 1 := by
  intro values values' a b result result' ha hb hr hr' le
  simp only [ExpressionLanguage.evaluate, ha, hb, Option.bind_some] at hr hr'
  cases a <;> cases b <;> simp only [Option.some.injEq, reduceCtorEq] at hr hr' <;> subst hr hr'
  · rfl
  · rfl
  · simp [valueLE, Value.order?] at le
  · rename_i a b
    have le : a ≤ b := by
      simp only [valueLE, Value.order?, Value.compare?, Bool.or_eq_true, beq_iff_eq, Option.some.injEq] at le
      rcases le with lt | eq
      · exact Int.le_of_lt (compareOfLessAndEq_lt.mp lt)
      · exact Int.le_of_eq (intOrder.eq eq)
    have days : a / microsPerDay ≤ b / microsPerDay := Int.ediv_le_ediv (by decide) le
    simp only [valueLE, Value.order?, Value.compare?, Bool.or_eq_true, beq_iff_eq, Option.some.injEq]
    rcases Int.lt_or_eq_of_le days with lt | eq
    · exact .inl (compareOfLessAndEq_lt.mpr lt)
    · exact .inr (eq ▸ intOrder.self _)

def region (name : Location) (max : OrderingKey) : Region :=
  { tracked :=
      { filePath := name, fileFormat := .parquet, maxOrderingKey := max, recordCount := 1, fileSizeInBytes := 1
        contentStats := none, keyMetadata := none }
    file := { format := .parquet, schema := ⟨0, []⟩, entries := [], sizeInBytes := 1, encrypted := false }
    entries := [], keys := [max] }

def regions : List Region := [
  region "day-0-to-1" [.integral 1, .integral 90000000000],
  region "day-2" [.integral 2, .integral 180000000000],
  region "day-2-to-4" [.integral 4, .integral 360000000000],
  region "day-5" [.integral 5, .integral 450000000000]]

/-- A filter for day `2` skips the first and the last region file. The third one can start with day `2`. -/
theorem range_skips_files :
    (regionsInRange { lower := some [.integral 2], upper := some [.integral 2] } none regions).map
    (·.tracked.filePath) =
      ["day-2", "day-2-to-4"] := rfl

end Iceberg.Index.DayRange
