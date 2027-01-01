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

import Iceberg.Index

/-!
# Writing an Index

The simplest writer that follows the specification. It is not part of the specification: a writer can work in any other
way that creates the same kind of files, for example in parallel, or by reusing region files.

* `Indexable`: the snapshots that can be indexed.
* `WriterChoices`: what the specification leaves to the writer.
* `writeExtract`: creates an extract. It sorts all index entries, and splits them into region files.

`Iceberg/Index/Proofs/Writer.lean` proves that the result follows all rules.
-/

open Iceberg.ExpressionLanguage (Context)

namespace Iceberg.Index

/-! ## Input -/

/-- Whether a snapshot can be indexed with an extract schema. -/
structure Indexable {Expr : Type} [ExpressionLanguage Expr] (context : Context Expr) (table : Table)
    (metadata : IndexMetadata Expr) (schema : Schema) (snapshot : Snapshot) : Prop where
  schema_matches_source : ∃ source, table.schemaOf? snapshot = some source ∧
    MatchesSource metadata.identityFields source schema
  metadata_columns_not_null : ∀ identity ∈ metadata.identityFields, maxFieldId < identity.sourceId →
    ∀ row ∈ snapshot.liveRows, (row identity.sourceId).isNull = false
  /-- An expression in `ordering-key` has a result for every live row. The result can be null. -/
  ordering_key_has_value : ∀ entries ∈ indexEntries? table metadata schema snapshot, ∀ entry ∈ entries,
    ∀ field ∈ metadata.statsFields, field.fieldId ∈ metadata.orderingKey →
      (fieldValue? context metadata schema entry field.fieldId).isSome

/-- What the specification leaves to the writer of an extract. -/
structure WriterChoices where
  extractId : Int
  timestampMs : Int
  format : FileFormat
  /-- The number of index entries after which the writer starts a new region file, as soon as the ordering key
  changes. -/
  targetRecordCount : Nat
  trackingFile : Location
  /-- The location of each region file, by its position in the tracking file. It can be relative. -/
  regionFile : Nat → Location
  keyId : Option String
  keyMetadata : List UInt8
  regionFileSize : List IndexEntry → Nat
  trackingFileSize : List TrackingFileEntry → Nat

/-- The rules for the choices of a writer. -/
structure WriterChoices.Valid {Expr : Type} (choices : WriterChoices) (metadata : IndexMetadata Expr)
    (snapshot : Snapshot) : Prop where
  region_files_unique : ∀ i j,
    resolve metadata.location (choices.regionFile i) = resolve metadata.location (choices.regionFile j) → i = j
  tracking_file_unique : ∀ i,
    resolve metadata.location (choices.regionFile i) ≠ resolve metadata.location choices.trackingFile
  encrypted : snapshot.keyId.isSome → choices.keyId.isSome

/-! ## Sorting and splitting index entries -/

/-- An index entry with its ordering key. -/
abbrev KeyedEntry := OrderingKey × IndexEntry

def insertByKey (entry : KeyedEntry) : List KeyedEntry → List KeyedEntry
  | [] => [entry]
  | next :: rest => if keyLE entry.1 next.1 then entry :: next :: rest else next :: insertByKey entry rest

/-- Sorts index entries in index order. -/
def sortByKey : List KeyedEntry → List KeyedEntry
  | [] => []
  | entry :: rest => insertByKey entry (sortByKey rest)

/-- Splits sorted index entries into region files. `current` are the index entries of the region file that is being
written.

A region file ends only where the ordering key changes, so it can have more than `target` index entries. -/
def splitByKey (target : Nat) (current : List KeyedEntry) : List KeyedEntry → List (List KeyedEntry)
  | [] => if current.isEmpty then [] else [current]
  | next :: rest =>
    if target ≤ current.length && current.getLast?.any (keyLT ·.1 next.1) then
      current :: splitByKey target [next] rest
    else
      splitByKey target (current ++ [next]) rest

/-! ## Writing files -/

/-- An extract with its files, before a commit adds it to the index metadata. -/
structure NewExtract where
  extract : Extract
  tracking : TrackingFile
  /-- The region files with their tracking file entries, in index order. -/
  regions : List (TrackingFileEntry × RegionFile)

/-- Writes a region file. `entries` are sorted and not empty. -/
def writeRegion (choices : WriterChoices) (schema : Schema) (entries : List KeyedEntry) (position : Nat) :
    TrackingFileEntry × RegionFile :=
  let file : RegionFile :=
    { format := choices.format
      schema
      entries := entries.map (·.2)
      sizeInBytes := choices.regionFileSize (entries.map (·.2))
      encrypted := choices.keyId.isSome }
  let tracked : TrackingFileEntry :=
    { filePath := choices.regionFile position
      fileFormat := file.format
      maxOrderingKey := (entries.getLast?.map (·.1)).getD []
      recordCount := file.entries.length
      fileSizeInBytes := file.sizeInBytes
      contentStats := none
      keyMetadata := choices.keyId.map fun _ => choices.keyMetadata }
  (tracked, file)

/-- Creates the files of an extract. `split` are the index entries of each region file, in index order. -/
def writeFiles (choices : WriterChoices) (schema : Schema) (snapshot : Snapshot) (split : List (List KeyedEntry)) :
    NewExtract :=
  let regions := split.zipIdx.map fun (entries, position) => writeRegion choices schema entries position
  let tracking : TrackingFile :=
    { entries := regions.map (·.1)
      sizeInBytes := choices.trackingFileSize (regions.map (·.1))
      encrypted := choices.keyId.isSome }
  let extract : Extract :=
    { extractId := choices.extractId
      sourceTableSnapshotId := snapshot.snapshotId
      extractSchemaId := schema.schemaId
      timestampMs := choices.timestampMs
      trackingFile := choices.trackingFile
      trackingFileSizeInBytes := tracking.sizeInBytes
      properties := []
      keyId := choices.keyId }
  { extract, tracking, regions }

/-- Creates an extract for a snapshot. The result is `none` if an index entry or its ordering key has no value. -/
def writeExtract {Expr : Type} [ExpressionLanguage Expr] (context : Context Expr) (table : Table)
    (metadata : IndexMetadata Expr) (schema : Schema) (choices : WriterChoices) (snapshot : Snapshot) :
    Option NewExtract := do
  let entries ← indexEntries? table metadata schema snapshot
  let keyed ← entries.mapM fun entry => (orderingKey? context metadata schema entry).map (·, entry)
  return writeFiles choices schema snapshot (splitByKey choices.targetRecordCount [] (sortByKey keyed))

/-- The files after the files of a new extract are written. -/
def NewExtract.store {Expr : Type} (new : NewExtract) (metadata : IndexMetadata Expr) (files : Files Expr) :
    Files Expr := fun location =>
  if location = metadata.trackingLocation new.extract then
    some (.tracking new.tracking)
  else
    match new.regions.find? (metadata.regionLocation ·.1 == location) with
    | some (_, file) => some (.region file)
    | none => files location

end Iceberg.Index
