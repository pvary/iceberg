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

import Iceberg.Index.Reader

/-!
# Proofs: Comparisons

The comparisons of the specification are orders: equal values are identical, swapping the arguments swaps the result,
and they are transitive. This holds for:

* The comparisons of numbers and bytes, which are defined for all arguments: `IsOrder`.
* The comparisons of values and ordering keys, which are not defined for all arguments: `valueOrder`, `keyOrder`.

It follows that:

* Values of a type that is allowed in ordering keys are equal to themselves and can be compared: `order_self`,
  `order_isSome`.
* Prefixes of ordered keys are ordered: `keyLE_take`.
-/

namespace Iceberg.Index

/-! ## Comparisons that are defined for all arguments -/

structure IsOrder {α : Type} (compare : α → α → Ordering) : Prop where
  eq : ∀ {a b}, compare a b = .eq → a = b
  swap : ∀ a b, compare b a = (compare a b).swap
  trans : ∀ {a b c}, compare a b = .lt → compare b c = .lt → compare a c = .lt

namespace IsOrder

variable {α β : Type} {compare : α → α → Ordering} {compare' : β → β → Ordering}

theorem self (order : IsOrder compare) (a : α) : compare a a = .eq := by
  have swap := order.swap a a
  cases h : compare a a <;> simp_all

/-- If `b` is not between `a` and `c`, `a` compares with `c` like `b` does. -/
theorem through (order : IsOrder compare) {a b c : α} {side : Ordering} (not_eq : side ≠ .eq)
    (hab : compare a b ≠ side.swap) (hbc : compare b c = side) : compare a c = side := by
  cases h : compare a b with
  | eq => exact order.eq h ▸ hbc
  | lt =>
    cases side with
    | lt => exact order.trans h hbc
    | eq => exact absurd rfl not_eq
    | gt => exact absurd h hab
  | gt =>
    cases side with
    | lt => exact absurd h hab
    | eq => exact absurd rfl not_eq
    | gt =>
      have ba : compare b a = .lt := by rw [order.swap a b, h]; rfl
      have cb : compare c b = .lt := by rw [order.swap b c, hbc]; rfl
      rw [order.swap c a, order.trans cb ba]; rfl

theorem then_eq {a b : Ordering} : a.then b = .eq ↔ a = .eq ∧ b = .eq := by cases a <;> simp [Ordering.then]

theorem then_swap (a b : Ordering) : (a.then b).swap = a.swap.then b.swap := by cases a <;> rfl

/-- Transitivity of a comparison that uses a second comparison if the first one is equal. -/
theorem then_trans (order : IsOrder compare) {a b c : α} {ab bc ac : Ordering}
    (second : ab = .lt → bc = .lt → ac = .lt) (hab : (compare a b).then ab = .lt) (hbc : (compare b c).then bc = .lt) :
    (compare a c).then ac = .lt := by
  cases h : compare a b <;> simp only [h, Ordering.then, reduceCtorEq] at hab
  · cases h' : compare b c <;> simp only [h', Ordering.then, reduceCtorEq] at hbc
    · rw [order.trans h h']; rfl
    · rw [← order.eq h', h]; rfl
  · rw [order.eq h]
    cases h' : compare b c <;> simp only [h', Ordering.then, reduceCtorEq] at hbc ⊢
    exact second hab hbc

theorem pair (order : IsOrder compare) (order' : IsOrder compare') :
    IsOrder fun a b : α × β => (compare a.1 b.1).then (compare' a.2 b.2) where
  eq h := Prod.ext (order.eq (then_eq.mp h).1) (order'.eq (then_eq.mp h).2)
  swap a b := by rw [then_swap, order.swap a.1, order'.swap a.2]
  trans := order.then_trans order'.trans

end IsOrder

theorem compareOfLessAndEq_lt {α : Type} [LT α] [DecidableLT α] [DecidableEq α] {a b : α} :
    compareOfLessAndEq a b = .lt ↔ a < b := by
  unfold compareOfLessAndEq
  by_cases h : a < b
  · simp [h]
  · by_cases eq : a = b <;> simp [h, eq]

theorem linearOrder {α : Type} [LT α] [DecidableLT α] [DecidableEq α] (asymm : ∀ a b : α, a < b → ¬ b < a)
    (total : ∀ a b : α, ¬ a < b → a ≠ b → b < a) (trans : ∀ a b c : α, a < b → b < c → a < c) :
    IsOrder fun a b : α => compareOfLessAndEq a b where
  eq {a b} h := by
    simp only [compareOfLessAndEq] at h
    split at h
    · cases h
    · split at h
      · assumption
      · cases h
  swap a b := by
    simp only [compareOfLessAndEq]
    by_cases lt : a < b
    · have ne : b ≠ a := fun h => asymm a b lt (h ▸ lt)
      simp [lt, asymm a b lt, ne]
    · by_cases eq : a = b
      · subst eq; simp [lt]
      · simp [lt, eq, total a b lt eq]
  trans hab hbc := compareOfLessAndEq_lt.mpr (trans _ _ _ (compareOfLessAndEq_lt.mp hab) (compareOfLessAndEq_lt.mp hbc))

theorem natOrder : IsOrder fun a b : Nat => compareOfLessAndEq a b := linearOrder (by omega) (by omega) (by omega)

theorem intOrder : IsOrder fun a b : Int => compareOfLessAndEq a b := linearOrder (by omega) (by omega) (by omega)

theorem byteOrder : IsOrder fun a b : UInt8 => compareOfLessAndEq a b :=
  linearOrder (fun _ _ => UInt8.lt_asymm) (fun _ _ h ne => UInt8.lt_of_le_of_ne (UInt8.not_lt.mp h) ne.symm)
    fun _ _ _ => UInt8.lt_trans

theorem ratOrder : IsOrder fun a b : Rat => compareOfLessAndEq a b :=
  linearOrder (fun _ _ h => Rat.not_lt.mpr (Rat.le_of_lt h))
    (fun _ _ h ne => Rat.lt_of_le_of_ne (Rat.not_lt.mp h) ne.symm) fun _ _ _ ab bc =>
      Rat.lt_of_le_of_ne (Rat.le_trans (Rat.le_of_lt ab) (Rat.le_of_lt bc)) fun same =>
        Rat.not_lt.mpr (Rat.le_of_lt bc) (same ▸ ab)

theorem numberOrder : IsOrder compareNumbers := intOrder.pair ratOrder

theorem bytesOrder : IsOrder compareBytes where
  eq {a b} h := by
    induction a generalizing b with
    | nil => cases b <;> simp_all [compareBytes]
    | cons x xs ih =>
      cases b with
      | nil => simp [compareBytes] at h
      | cons y ys =>
        have h := IsOrder.then_eq.mp h
        rw [byteOrder.eq h.1, ih h.2]
  swap a b := by
    induction a generalizing b with
    | nil => cases b <;> rfl
    | cons x xs ih =>
      cases b with
      | nil => rfl
      | cons y ys => simp only [compareBytes, IsOrder.then_swap, ih ys, byteOrder.swap x y]
  trans {a b c} hab hbc := by
    induction a generalizing b c with
    | nil => cases b <;> cases c <;> simp_all [compareBytes]
    | cons x xs ih =>
      cases b with
      | nil => simp [compareBytes] at hab
      | cons y ys =>
        cases c with
        | nil => simp [compareBytes] at hbc
        | cons z zs => exact byteOrder.then_trans ih hab hbc

/-! ## Comparisons of values and ordering keys -/

structure IsPartialOrder {α : Type} (compare : α → α → Option Ordering) : Prop where
  eq : ∀ {a b}, compare a b = some .eq → a = b
  swap : ∀ a b, compare b a = (compare a b).map .swap
  trans : ∀ {a b c}, compare a b = some .lt → compare b c = some .lt → compare a c = some .lt

theorem valueOrder : IsPartialOrder Value.order? where
  eq {a b} h := by
    cases a <;> cases b <;> simp only [Value.order?, Value.compare?, Option.some.injEq, reduceCtorEq] at h <;>
      first
        | rfl
        | rw [intOrder.eq h]
        | rw [bytesOrder.eq h]
        | rw [String.toByteArray_inj.mp (ByteArray.ext (Array.toList_inj.mp (bytesOrder.eq h)))]
        | (rename_i x y; have h := natOrder.eq h; cases x <;> cases y <;> first | rfl | cases h)
  swap a b := by
    cases a <;> cases b <;>
      simp only [Value.order?, Value.compare?, Option.map_some, Option.map_none, Ordering.swap] <;>
      first
        | rfl
        | (congr 1; first | exact natOrder.swap _ _ | exact intOrder.swap _ _ | exact bytesOrder.swap _ _)
  trans {a b c} hab hbc := by
    cases a <;> cases b <;> simp only [Value.order?, Value.compare?, Option.some.injEq, reduceCtorEq] at hab <;>
      cases c <;> simp only [Value.order?, Value.compare?, Option.some.injEq, reduceCtorEq] at hbc ⊢ <;>
      first | exact natOrder.trans hab hbc | exact intOrder.trans hab hbc | exact bytesOrder.trans hab hbc

/-- Keys that are equal in index order are identical, so a lookup finds the rows for which a filter is true. -/
theorem keyOrder : IsPartialOrder compareKeys where
  eq {a b} h := by
    induction a generalizing b with
    | nil => cases b <;> simp_all [compareKeys]
    | cons x xs ih =>
      cases b with
      | nil => simp [compareKeys] at h
      | cons y ys =>
        simp only [compareKeys] at h
        split at h
        · rename_i first; rw [valueOrder.eq first, ih h]
        · rename_i first; exact absurd h first
  swap a b := by
    induction a generalizing b with
    | nil => cases b <;> rfl
    | cons x xs ih =>
      cases b with
      | nil => rfl
      | cons y ys =>
        simp only [compareKeys, valueOrder.swap x y]
        rcases x.order? y with _ | _ | _ | _ <;> simp [Ordering.swap, ih]
  trans {a b c} hab hbc := by
    induction a generalizing b c with
    | nil => cases b <;> simp [compareKeys] at hab
    | cons x xs ih =>
      cases b with
      | nil => simp [compareKeys] at hab
      | cons y ys =>
        cases c with
        | nil => simp [compareKeys] at hbc
        | cons z zs =>
          simp only [compareKeys] at hab hbc ⊢
          split at hab
          · rename_i hxy
            rw [valueOrder.eq hxy]
            split at hbc
            · exact ih hab hbc
            · exact hbc
          · split at hbc
            · rename_i hyz; rw [← valueOrder.eq hyz, hab]
            · rw [valueOrder.trans hab hbc]

/-! ### Values that are allowed in ordering keys -/

/-- A value of a type that is allowed in an ordering key is equal to itself, so an existing key can be looked up. -/
theorem order_self (type : PrimitiveType) (ordered : type.isOrdered) (v : Value)
    (hv : (IcebergType.primitive type).admits false v) : v.order? v = some .eq := by
  cases type <;> cases v <;>
    simp_all [IcebergType.admits, PrimitiveType.admits, PrimitiveType.isOrdered, Value.order?, Value.compare?,
      natOrder.self, intOrder.self, bytesOrder.self]

/-- Any two values of a type that is allowed in an ordering key can be compared. -/
theorem order_isSome (type : PrimitiveType) (ordered : type.isOrdered) (a b : Value)
    (ha : (IcebergType.primitive type).admits false a) (hb : (IcebergType.primitive type).admits false b) :
    (a.order? b).isSome := by
  cases type <;> cases a <;> cases b <;>
    simp_all [IcebergType.admits, PrimitiveType.admits, PrimitiveType.isOrdered, Value.order?, Value.compare?]

/-! ### Order of ordering keys -/

theorem keyLT_iff {a b : OrderingKey} : keyLT a b ↔ compareKeys a b = some .lt := by simp [keyLT]

theorem keyLE_iff {a b : OrderingKey} : keyLE a b ↔ compareKeys a b = some .lt ∨ compareKeys a b = some .eq := by
  simp [keyLE, keyLT]

theorem not_keyLE_of_keyLT {a b : OrderingKey} (h : keyLT a b) : keyLE b a = false := by
  simp [keyLE, keyLT, keyOrder.swap a b, keyLT_iff.mp h, Ordering.swap]

theorem eq_of_keyLE {a b : OrderingKey} (hab : keyLE a b) (hba : keyLE b a) : a = b := by
  rcases keyLE_iff.mp hab with lt | eq
  · rw [not_keyLE_of_keyLT (keyLT_iff.mpr lt)] at hba; cases hba
  · exact keyOrder.eq eq

theorem keyLT_of_keyLE_of_keyLT {a b c : OrderingKey} (hab : keyLE a b) (hbc : keyLT b c) : keyLT a c := by
  rcases keyLE_iff.mp hab with lt | eq
  · exact keyLT_iff.mpr (keyOrder.trans lt (keyLT_iff.mp hbc))
  · exact keyOrder.eq eq ▸ hbc

theorem keyLT_of_keyLT_of_keyLE {a b c : OrderingKey} (hab : keyLT a b) (hbc : keyLE b c) : keyLT a c := by
  rcases keyLE_iff.mp hbc with lt | eq
  · exact keyLT_iff.mpr (keyOrder.trans (keyLT_iff.mp hab) lt)
  · exact keyOrder.eq eq ▸ hab

/-- Prefixes of ordered keys are ordered. -/
theorem keyLE_take {a b : OrderingKey} (h : keyLE a b) (n : Nat) : keyLE (a.take n) (b.take n) := by
  induction n generalizing a b with
  | zero => simp [keyLE, keyLT, compareKeys]
  | succ n ih =>
    cases a <;> cases b <;> simp only [keyLE_iff, compareKeys, List.take_nil, List.take_succ_cons, reduceCtorEq,
      or_self] at h ⊢
    · simp
    · split at h
      · exact keyLE_iff.mp (ih (keyLE_iff.mpr h))
      · exact h

end Iceberg.Index
