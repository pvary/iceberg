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

import Iceberg.Index.Proofs.Evolution
import Iceberg.Index.Proofs.Lookup
import Iceberg.Index.Proofs.Source

/-!
# Proofs: Commits

* A commit is accepted only if no other commit happened since the writer read the metadata:
  `commit_saw_latest_metadata`.
* These changes keep an index valid, for every reader:
  * Deleting files that no extract references: `delete_keeps_valid`.
  * Writing files: `write_keeps_valid`.
  * Committing new index metadata, also for a snapshot that is no longer in the table: `commit_keeps_valid`.
  * Adding snapshots to the source table and expiring them: `table_change_keeps_valid`.
* It follows that an index is valid in every state that it can reach, and that its lookups are exact: `reachable_valid`,
  `reachable_lookup_exact`.
* An extract ID always identifies the same extract: `extract_id_identifies_extract`.
-/

open Iceberg.ExpressionLanguage (Context)

namespace Iceberg.Index

theorem swap_some {Expr : Type} {state state' : IndexState Expr} {base : Option Location} {next : Location}
    (h : state.swap base next = some state') : state.current = base ∧
      state' = { state with current := some next, committed := next :: state.committed } := by
  unfold IndexState.swap at h
  split at h
  · exact ⟨by assumption, (Option.some.inj h).symm⟩
  · cases h

/-! ## Stale commits -/

variable {Expr : Type} [ExpressionLanguage Expr]

/-- Whether a base is outdated for good: it was the current metadata file, but no longer is. `none` is the base of a
commit that creates the index. -/
def Superseded (base : Option Location) (state : IndexState Expr) : Prop :=
  state.current ≠ base ∧ ∀ location, base = some location → location ∈ state.committed

/-- Names of metadata files are not reused, so a commit makes every base that was current before outdated. -/
theorem commit_supersedes {writer : Context Expr} {history : List Table} {state state' : IndexState Expr}
    {base base' : Option Location} {next : Location} {new : IndexMetadata Expr}
    (commit : state.ValidCommit writer history base' next new) (swapped : state.swap base' next = some state')
    (was_current : ∀ location, base = some location → location ∈ state.committed) : Superseded base state' := by
  obtain ⟨_, rfl⟩ := swap_some swapped
  exact ⟨fun same => commit.never_committed (was_current next same.symm), fun l h => .tail _ (was_current l h)⟩

theorem current_was_committed {system : System Expr} (reachable : System.Reachable system) :
    ∀ location, system.index.current = some location → location ∈ system.index.committed := by
  induction reachable with
  | initial => nofun
  | step _ step ih =>
    cases step with
    | table => exact ih
    | index _ step =>
      cases step with
      | write | delete => exact ih
      | commit _ _ _ _ _ _ _ swapped =>
        obtain ⟨_, rfl⟩ := swap_some swapped
        exact fun location h => Option.some.inj h ▸ .head _

/-- After any number of steps, either no commit happened, or the metadata file that was current is outdated. -/
theorem unchanged_or_superseded {system system' : System Expr} (reachable : System.Reachable system)
    (steps : System.Steps system system') :
    (system'.index.current = system.index.current ∧ system'.index.committed = system.index.committed) ∨
      Superseded system.index.current system'.index := by
  induction steps with
  | refl => exact .inl ⟨rfl, rfl⟩
  | step _ step ih =>
    cases step with
    | table => exact ih
    | index _ step =>
      cases step with
      | write | delete => exact ih
      | commit _ _ state' _ _ _ commit swapped =>
        suffices Superseded system.index.current state' from .inr this
        refine commit_supersedes commit swapped fun location h => ?_
        rcases ih with ⟨_, committed⟩ | superseded
        · exact committed ▸ current_was_committed reachable location h
        · exact superseded.2 location h

/-- A commit is accepted only if no other commit happened since the writer read the metadata, no matter how many steps
are in between. A writer can therefore never overwrite metadata that it has not seen. -/
theorem commit_saw_latest_metadata {read now : System Expr} (reachable : System.Reachable read)
    (steps : System.Steps read now) {next : Location} {committed : IndexState Expr}
    (accepted : now.index.swap read.index.current next = some committed) :
    now.index.committed = read.index.committed := by
  rcases unchanged_or_superseded reachable steps with ⟨_, same⟩ | ⟨moved, _⟩
  · exact same
  · exact absurd (swap_some accepted).1 moved

/-! ## Reading an extract depends only on its files -/

theorem readExtract_congr (context : Context Expr) (metadata : IndexMetadata Expr) {files files' : Files Expr}
    {extract : Extract} (tracking : files'.tracking? (metadata.trackingLocation extract) =
      files.tracking? (metadata.trackingLocation extract))
    (regions : ∀ file ∈ files.tracking? (metadata.trackingLocation extract), ∀ entry ∈ file.entries,
      files'.region? (metadata.regionLocation entry) = files.region? (metadata.regionLocation entry)) :
    readExtract context metadata files' extract = readExtract context metadata files extract := by
  simp only [readExtract, tracking]
  congr 1; funext schema
  cases h : files.tracking? (metadata.trackingLocation extract) with
  | none => rfl
  | some file =>
    simp only [Option.bind_eq_bind, Option.bind_some]
    rw [mapM_congr fun entry mem => ?_]
    simp only [readRegion, regions file h entry mem]

/-- If the files that an extract needs are unchanged, the extract is still readable and correct. -/
theorem keeps_valid_of_same_files {context : Context Expr} {table : Table} {state : IndexState Expr}
    {files' : Files Expr} (valid : state.Valid context table)
    (current : ∀ location, state.current = some location → files'.metadata? location = state.files.metadata? location)
    (same : ∀ metadata ∈ state.currentMetadata?, ∀ extract ∈ metadata.extracts,
      readExtract context metadata files' extract = readExtract context metadata state.files extract) :
    ({ state with files := files' } : IndexState Expr).Valid context table := by
  intro location h
  obtain ⟨metadata, file, wf, uuid, extracts⟩ := valid location h
  have is_current : metadata ∈ state.currentMetadata? := by
    have h : state.current = some location := h
    simp [IndexState.currentMetadata?, h, file]
  refine ⟨metadata, (current location h).trans file, wf, uuid, fun extract mem => ?_⟩
  obtain ⟨⟨data, read, data_valid⟩, correct⟩ := extracts extract mem
  refine ⟨⟨data, (same metadata is_current extract mem).trans read, data_valid⟩, fun snapshot hs id => ?_⟩
  obtain ⟨data, read, rest⟩ := correct snapshot hs id
  exact ⟨data, (same metadata is_current extract mem).trans read, rest⟩

/-! ## Deleting files -/

/-- Deleting a file that no extract of the current index metadata references keeps an index valid. -/
theorem delete_keeps_valid (context : Context Expr) (table : Table) (state : IndexState Expr) (location : Location)
    (unreferenced : ¬ state.Referenced location) (valid : state.Valid context table) :
    (state.delete location).Valid context table := by
  have other {l : Location} (h : l ≠ location) : (state.delete location).files l = state.files l := by
    simp [IndexState.delete, h]
  refine keeps_valid_of_same_files (files' := (state.delete location).files) valid ?_ ?_
  · intro l h
    simp only [Files.metadata?, other fun same => unreferenced (.inl (same ▸ h))]
  · intro metadata hm extract he
    refine readExtract_congr context metadata ?_ ?_
    · simp only [Files.tracking?]
      rw [other fun same => unreferenced (.inr ⟨metadata, hm, extract, he, .inl same.symm⟩)]
    · intro file hf entry hen
      simp only [Files.region?]
      rw [other fun same => unreferenced (.inr ⟨metadata, hm, extract, he, .inr ⟨file, hf, entry, hen, same.symm⟩⟩)]

/-! ## Writing files -/

/-- Writing a file at a new location keeps an index valid. -/
theorem write_keeps_valid (context : Context Expr) (table : Table) (state : IndexState Expr) (location : Location)
    (file : File Expr) (new : state.files location = none) (valid : state.Valid context table) :
    (state.write location file).Valid context table := by
  have other {l : Location} (h : state.files l ≠ none) : (state.write location file).files l = state.files l := by
    simp [IndexState.write, show l ≠ location from fun same => h (same ▸ new)]
  refine keeps_valid_of_same_files (files' := (state.write location file).files) valid ?_ ?_
  · intro l h
    obtain ⟨metadata, file, _⟩ := valid l h
    simp only [Files.metadata?] at file ⊢
    rw [other fun missing => by simp [missing] at file]
  · intro metadata hm extract he
    obtain ⟨l, current, file⟩ := Option.bind_eq_some_iff.mp hm
    obtain ⟨metadata', file', _, _, extracts⟩ := valid l current
    obtain rfl := Option.some.inj (file.symm.trans file')
    obtain ⟨data, read, _⟩ := (extracts extract he).1
    obtain ⟨_, tracking, regions⟩ := readExtract_some read
    refine readExtract_congr context metadata ?_ fun tracking' ht' entry hen => ?_
    · simp only [Files.tracking?] at tracking ⊢
      rw [other fun missing => by simp [missing] at tracking]
    · obtain rfl := Option.some.inj (tracking.symm.trans ht')
      obtain ⟨_, _, read⟩ := mem_of_mapM_left regions hen
      have region := (readRegion_some read).1
      simp only [Files.region?] at region ⊢
      rw [other fun missing => by simp [missing] at region]

/-! ## Extracts under another context or updated index metadata

Two index metadata files give the same meaning to index data if they agree on everything that reading depends on. -/

/-- Whether index data has the same meaning for a reader of `new` as for a reader of `old`. -/
structure SameMeaning (context context' : Context Expr) (old new : IndexMetadata Expr) : Prop where
  identity_fields : new.identityFields.Perm old.identityFields
  identity_ids_unique : (old.identityFields.map (·.fieldId)).Nodup
  ordering_key : new.orderingKey = old.orderingKey
  stats_ids : (new.statsFields.map (·.fieldId)).Perm (old.statsFields.map (·.fieldId))
  field_type : ∀ schema id, new.fieldType? schema id = old.fieldType? schema id
  field_value : ∀ schema entry id, fieldValue? context' new schema entry id = fieldValue? context old schema entry id
  /-- Only the type of bounds can be promoted. -/
  stats_type : ∀ schema id, ∀ type ∈ new.statsType? schema id, ∃ old_type ∈ old.statsType? schema id,
    old_type.WidensTo type

namespace SameMeaning

variable {context context' : Context Expr} {old new : IndexMetadata Expr}

theorem ordering_key_value (same : SameMeaning context context' old new) (schema : Schema) :
    orderingKey? context' new schema = orderingKey? context old schema := by
  funext entry
  rw [orderingKey?, orderingKey?, same.ordering_key]
  exact mapM_congr fun id _ => same.field_value schema entry id

theorem promoted_value (same : SameMeaning context context' old new) (written schema : Schema) (entry : IndexEntry)
    (id : FieldId) :
    promotedFieldValue? context' new written schema entry id =
      promotedFieldValue? context old written schema entry id := by
  simp only [promotedFieldValue?, same.field_type, same.field_value]

theorem stats_value (same : SameMeaning context context' old new) (schema : Schema) (type : IcebergType)
    (id : FieldId) :
    statsValue? context' new schema type id = statsValue? context old schema type id := by
  funext entry
  simp only [statsValue?, same.field_type, same.field_value]

theorem read_region (same : SameMeaning context context' old new) {files : Files Expr} (schema : Schema)
    {tracked : TrackingFileEntry}
    (same_file : files.region? (new.regionLocation tracked) = files.region? (old.regionLocation tracked)) :
    readRegion context' new files schema tracked = readRegion context old files schema tracked := by
  simp only [readRegion, same_file, same.ordering_key_value]

theorem region_valid (same : SameMeaning context context' old new) {schema : Schema} {region : Region}
    (valid : region.Valid context old schema) : region.Valid context' new schema :=
  { valid with
    ordering_key_values_unchanged := fun field hf key pair hp => by
      rw [same.promoted_value, same.field_value]
      have mem := same.stats_ids.mem_iff.mp (List.mem_map_of_mem hf)
      obtain ⟨field', hf', id⟩ := List.mem_map.mp mem
      have id : field'.fieldId = field.fieldId := id
      rw [← id]
      exact valid.ordering_key_values_unchanged field' hf' (by rw [id, ← same.ordering_key]; exact key) pair hp
    stats_fields_exist := by simp only [same.stats_ids.mem_iff]; exact valid.stats_fields_exist
    stats_type := fun stats hs field hf type ht => by
      obtain ⟨old_type, h, widens⟩ := same.stats_type schema field.fieldId type ht
      exact widensTo_trans (valid.stats_type stats hs field hf old_type h) widens
    stats_have_values := by
      simp only [same.stats_value, same.field_type]; exact valid.stats_have_values
    stats_describe_entries := by
      simp only [same.stats_value]; exact valid.stats_describe_entries }

theorem data_valid (same : SameMeaning context context' old new) {extract : Extract} {data : ExtractData}
    (valid : data.Valid context old extract) : data.Valid context' new extract :=
  { valid with regions_valid := fun region hr => same.region_valid (valid.regions_valid region hr) }

theorem data_indexes (same : SameMeaning context context' old new) {table : Table} {extract : Extract}
    {snapshot : Snapshot} {data : ExtractData} (indexes : data.Indexes table old extract snapshot) :
    data.Indexes table new extract snapshot :=
  { indexes with
    schema_matches_source := by
      simp only [matchesSource_perm same.identity_fields]; exact indexes.schema_matches_source
    metadata_columns_not_null := by
      simp only [same.identity_fields.mem_iff]; exact indexes.metadata_columns_not_null
    complete := by
      have entries : indexEntries? table new data.schema snapshot = indexEntries? table old data.schema snapshot := by
        simp only [indexEntries?, indexEntry_perm same.identity_fields same.identity_ids_unique]
      rw [entries]; exact indexes.complete }

theorem read_extract (same : SameMeaning context context' old new) {files : Files Expr} {extract : Extract}
    (schema : new.schema? extract.extractSchemaId = old.schema? extract.extractSchemaId)
    (same_files : extract.ResolvesToSameFiles old new files) :
    readExtract context' new files extract = readExtract context old files extract := by
  simp only [readExtract, schema, same_files.1]
  congr 1; funext schema
  cases found : files.tracking? (old.trackingLocation extract) with
  | none => rfl
  | some tracking =>
    simp only [Option.bind_eq_bind, Option.bind_some]
    rw [mapM_congr fun tracked mem => same.read_region schema (same_files.2 tracking found tracked mem)]

end SameMeaning

/-- Index data has the same meaning in every context, because the expressions of stats-only fields are pure. -/
theorem sameMeaning_of_pure {metadata : IndexMetadata Expr} (wf : metadata.WellFormed)
    (context context' : Context Expr) : SameMeaning context context' metadata metadata where
  identity_fields := .refl _
  identity_ids_unique := wf.identity_field_ids_unique
  ordering_key := rfl
  stats_ids := .refl _
  field_type _ _ := rfl
  field_value schema entry id := congrFun (fieldValue_same_in_every_context wf context' context schema entry) id
  stats_type _ _ type h := ⟨type, h, .inl rfl⟩

/-- An extract that is correct for its writer is correct for every reader. -/
theorem correct_in_every_context {metadata : IndexMetadata Expr} (wf : metadata.WellFormed)
    (context context' : Context Expr) {table : Table} {files : Files Expr} {snapshot : Snapshot} {extract : Extract}
    (correct : extract.Correct context table metadata files snapshot) :
    extract.Correct context' table metadata files snapshot := by
  obtain ⟨data, read, valid, indexes⟩ := correct
  have same := sameMeaning_of_pure wf context context'
  exact ⟨data, (same.read_extract rfl ⟨rfl, fun _ _ _ _ => rfl⟩).trans read, same.data_valid valid, indexes⟩

theorem readable_in_every_context {metadata : IndexMetadata Expr} (wf : metadata.WellFormed)
    (context context' : Context Expr) {files : Files Expr} {extract : Extract}
    (readable : extract.Readable context metadata files) : extract.Readable context' metadata files := by
  obtain ⟨data, read, valid⟩ := readable
  have same := sameMeaning_of_pure wf context context'
  exact ⟨data, (same.read_extract rfl ⟨rfl, fun _ _ _ _ => rfl⟩).trans read, same.data_valid valid⟩

omit [ExpressionLanguage Expr] in
theorem evolved_stats_fields {old new : List (StatsField Expr)} (unique : (new.map (·.fieldId)).Nodup)
    (ids : (new.map (·.fieldId)).Perm (old.map (·.fieldId)))
    (evolve : ∀ field ∈ old, ∀ evolved ∈ new, evolved.fieldId = field.fieldId → StatsFieldEvolvesTo field evolved)
    (id : FieldId) :
    (new.find? (·.fieldId == id)).map (·.expr) = (old.find? (·.fieldId == id)).map (·.expr) ∧
      ∀ field ∈ new.find? (·.fieldId == id), ∃ old_field ∈ old.find? (·.fieldId == id),
        old_field.dataType.WidensTo field.dataType := by
  cases found : new.find? (·.fieldId == id) with
  | some evolved =>
    have mem := List.mem_of_find?_eq_some found
    have same_id : evolved.fieldId = id := by simpa using List.find?_some found
    obtain ⟨field, hf, same⟩ := List.mem_map.mp (ids.mem_iff.mp (List.mem_map_of_mem mem))
    have evolves := evolve field hf evolved mem same.symm
    have found_old : old.find? (·.fieldId == id) = some field :=
      same_id ▸ same ▸ find_of_nodup (ids.nodup_iff.mp unique) hf
    rw [found_old]
    exact ⟨congrArg some evolves.same_expr,
      fun _ h => ⟨field, rfl, Option.some.inj h ▸ evolves.data_type_widens⟩⟩
  | none =>
    have found_old : old.find? (·.fieldId == id) = none := List.find?_eq_none.mpr fun field hf same => by
      obtain ⟨evolved, mem, same_id⟩ := List.mem_map.mp (ids.mem_iff.mpr (List.mem_map_of_mem hf))
      exact List.find?_eq_none.mp found evolved mem (by simpa [same_id] using same)
    rw [found_old]
    exact ⟨rfl, nofun⟩

/-- A valid update does not change the meaning of index data. -/
theorem sameMeaning_of_update {old new : IndexMetadata Expr} {location : Location}
    (update : ValidUpdate old new location) (wf : new.WellFormed) (context : Context Expr) :
    SameMeaning context context old new := by
  have evolved := evolved_stats_fields wf.stats_field_ids_unique update.same_stats_field_ids update.stats_fields_evolve
  have identity_ids_unique := (update.same_identity_fields.map (·.fieldId)).nodup_iff.mp wf.identity_field_ids_unique
  refine ⟨update.same_identity_fields, identity_ids_unique, update.same_ordering_key, update.same_stats_field_ids,
    fun schema id => ?_, fun schema entry id => ?_, fun schema id type h => ?_⟩
  case refine_3 =>
    obtain ⟨same_expr, widens⟩ := evolved id
    simp only [IndexMetadata.statsType?, IndexMetadata.statsField?] at h ⊢
    cases hn : new.statsFields.find? (·.fieldId == id) with
    | some field =>
      obtain ⟨old_field, ho, widens⟩ := widens field hn
      rw [hn] at h
      exact ⟨_, by rw [Option.mem_def.mp ho]; rfl, Option.some.inj h ▸ widens⟩
    | none =>
      have ho : old.statsFields.find? (·.fieldId == id) = none := by simpa [hn] using same_expr.symm
      rw [hn] at h
      exact ⟨type, by rw [ho]; exact h, .inl rfl⟩
  all_goals
    have expr := (evolved id).1
    simp only [IndexMetadata.fieldType?, fieldValue?, IndexMetadata.statsField?]
    cases hn : new.statsFields.find? (·.fieldId == id) <;> cases ho : old.statsFields.find? (·.fieldId == id) <;>
      simp_all

/-- An extract that a valid update keeps is still correct. -/
theorem kept_extract_correct {old new : IndexMetadata Expr} {location : Location}
    (update : ValidUpdate old new location) (wf : new.WellFormed) {context : Context Expr} {table : Table}
    {files : Files Expr} {snapshot : Snapshot}
    {extract : Extract} (kept : extract ∈ new.extracts)
    (same_files : extract.ResolvesToSameFiles old new files)
    (correct : extract.Correct context table old files snapshot) :
    extract.Correct context table new files snapshot := by
  obtain ⟨data, read, valid, indexes⟩ := correct
  have same := sameMeaning_of_update update wf context
  have schema : new.schema? extract.extractSchemaId = old.schema? extract.extractSchemaId := by
    have found := (readExtract_some read).1
    have id : data.schema.schemaId = extract.extractSchemaId := by simpa using List.find?_some found
    have mem := update.referenced_schemas_kept data.schema (List.mem_of_find?_eq_some found) ⟨extract, kept, id.symm⟩
    rw [found, IndexMetadata.schema?, ← id]
    exact find_of_nodup wf.schema_ids_unique mem
  exact ⟨data, (same.read_extract schema same_files).trans read, same.data_valid valid, same.data_indexes indexes⟩

/-! ## Commits -/

/-- An extract is correct for every version of the table that has its snapshot, because snapshots do not change. -/
theorem correct_in_other_version {context : Context Expr} {table table' : Table} {metadata : IndexMetadata Expr}
    {files : Files Expr} {snapshot : Snapshot} {extract : Extract}
    (same : table'.schemaOf? snapshot = table.schemaOf? snapshot)
    (correct : extract.Correct context table metadata files snapshot) :
    extract.Correct context table' metadata files snapshot := by
  obtain ⟨data, read, valid, indexes⟩ := correct
  have entries : indexEntries? table' metadata data.schema snapshot =
      indexEntries? table metadata data.schema snapshot := by simp only [indexEntries?, same]
  exact ⟨data, read, valid, { indexes with
    schema_matches_source := same ▸ indexes.schema_matches_source
    complete := entries ▸ indexes.complete }⟩

/-- Whether the snapshots of a table are the same in all earlier versions that have them. -/
def SnapshotsUnchanged (history : List Table) (table : Table) : Prop :=
  ∀ past ∈ history, ∀ old ∈ past.snapshots, ∀ snapshot ∈ table.snapshots, old.snapshotId = snapshot.snapshotId →
    old = snapshot ∧ table.schemaOf? snapshot = past.schemaOf? snapshot

/-- A valid commit keeps an index valid, for every reader. A new extract can be for a snapshot that expired. -/
theorem commit_keeps_valid {writer : Context Expr} {history : List Table} {table : Table}
    {state state' : IndexState Expr} {base : Option Location} {next : Location} {new : IndexMetadata Expr}
    (table_in_history : table ∈ history) (unchanged : SnapshotsUnchanged history table)
    (commit : state.ValidCommit writer history base next new) (swapped : state.swap base next = some state')
    (context : Context Expr) (valid : state.Valid context table) : state'.Valid context table := by
  obtain ⟨current, rfl⟩ := swap_some swapped
  intro location h
  obtain rfl := Option.some.inj h
  refine ⟨new, commit.written, commit.well_formed, commit.indexes_table table table_in_history, fun extract mem => ?_⟩
  refine ⟨readable_in_every_context commit.well_formed _ _ (commit.extracts_readable extract mem), ?_⟩
  intro snapshot hs id
  have correct_if_new {schemas : List Schema} (added : state.ValidNewExtract writer history schemas new extract) :
      extract.Correct context table new state.files snapshot := by
    obtain ⟨past, hp, old, ho, correct⟩ := added.correct
    have id' : old.snapshotId = extract.sourceTableSnapshotId := by
      obtain ⟨_, _, _, indexes⟩ := correct; exact indexes.snapshot_id
    obtain ⟨rfl, same⟩ := unchanged past hp old ho snapshot hs (id'.trans id.symm)
    exact correct_in_other_version same (correct_in_every_context commit.well_formed _ _ correct)
  cases base with
  | none => exact correct_if_new ((commit.create rfl).2 extract mem)
  | some location =>
    obtain ⟨old, file, update, added, kept⟩ := commit.update location rfl
    by_cases was_there : extract ∈ old.extracts
    · obtain ⟨old', file', _, _, extracts⟩ := valid location current
      obtain rfl := Option.some.inj (file.symm.trans file')
      exact kept_extract_correct update commit.well_formed mem (kept extract mem was_there)
        ((extracts extract was_there).2 snapshot hs id)
    · exact correct_if_new (added extract mem was_there)

/-! ## Changes of the source table -/

/-- Adding and expiring snapshots keeps an index valid. Every extract must be for a snapshot that is or was in the
table, so that no new snapshot has its ID. -/
theorem table_change_keeps_valid (context : Context Expr) (system : System Expr) (new : Table)
    (change : system.ValidTableChange new) (valid : system.index.Valid context system.table)
    (known : ∀ metadata ∈ system.index.currentMetadata?, ∀ extract ∈ metadata.extracts,
      extract.sourceTableSnapshotId ∈ system.snapshotIds) : system.index.Valid context new := by
  intro location current
  obtain ⟨metadata, file, wf, uuid, extracts⟩ := valid location current
  refine ⟨metadata, file, wf, uuid.trans change.same_table_uuid.symm, fun extract mem => ?_⟩
  refine ⟨(extracts extract mem).1, fun snapshot hs id => ?_⟩
  rcases change.snapshots_unchanged snapshot hs with ⟨old, same⟩ | new_id
  · exact correct_in_other_version same ((extracts extract mem).2 snapshot old id)
  · have current_metadata : metadata ∈ system.index.currentMetadata? := by
      simp [IndexState.currentMetadata?, current, file]
    exact absurd (id ▸ known metadata current_metadata extract mem) new_id

/-! ## Reachable states -/

omit [ExpressionLanguage Expr] in
theorem currentMetadata_write {state : IndexState Expr} {location : Location} (file : File Expr)
    (new : state.files location = none) (exist : state.current.isSome → state.currentMetadata?.isSome) :
    (state.write location file).currentMetadata? = state.currentMetadata? := by
  cases h : state.current with
  | none => simp [IndexState.currentMetadata?, IndexState.write, h]
  | some l =>
    have ne : l ≠ location := fun same => by
      simpa [IndexState.currentMetadata?, Files.metadata?, h, same, new] using exist (by simp [h])
    simp [IndexState.currentMetadata?, IndexState.write, Files.metadata?, h, ne]

omit [ExpressionLanguage Expr] in
theorem currentMetadata_delete {state : IndexState Expr} {location : Location}
    (unreferenced : ¬ state.Referenced location) :
    (state.delete location).currentMetadata? = state.currentMetadata? := by
  cases h : state.current with
  | none => simp [IndexState.currentMetadata?, IndexState.delete, h]
  | some l =>
    have ne : l ≠ location := fun same => unreferenced (.inl (same ▸ h))
    simp [IndexState.currentMetadata?, IndexState.delete, Files.metadata?, h, ne]

/-- What holds in every reachable state. The index is valid for every reader. -/
structure System.Invariant (system : System Expr) : Prop where
  snapshot_ids_unique : (system.table.snapshots.map (·.snapshotId)).Nodup
  table_in_history : system.table ∈ system.history
  snapshots_unchanged : SnapshotsUnchanged system.history system.table
  files_written : ∀ location, (system.index.files location).isSome → location ∈ system.index.written
  current_exists : system.index.current.isSome → system.index.currentMetadata?.isSome
  current_well_formed : ∀ metadata ∈ system.index.currentMetadata?, metadata.WellFormed
  extracts_known : ∀ metadata ∈ system.index.currentMetadata?, ∀ extract ∈ metadata.extracts,
    extract.sourceTableSnapshotId ∈ system.snapshotIds ∧ extract.extractId ∈ system.index.extractIds
  valid : ∀ context, system.index.Valid context system.table

theorem new_location_is_empty {system : System Expr} (invariant : system.Invariant) {location : Location}
    (unused : location ∉ system.index.written) : system.index.files location = none := by
  cases h : system.index.files location with
  | none => rfl
  | some _ => exact absurd (invariant.files_written location (by simp [h])) unused

theorem index_step_keeps_invariant {system : System Expr} {index : IndexState Expr} (invariant : system.Invariant)
    (step : IndexState.Step system.history system.index index) : ({ system with index } : System Expr).Invariant := by
  cases step with
  | write _ location file unused =>
    have new := new_location_is_empty invariant unused
    have current := currentMetadata_write file new invariant.current_exists
    refine ⟨invariant.snapshot_ids_unique, invariant.table_in_history, invariant.snapshots_unchanged,
      fun l h => ?_, ?_, ?_, ?_, fun context =>
      write_keeps_valid context _ _ location file new (invariant.valid context)⟩
    · by_cases same : l = location
      · exact same ▸ .head _
      · exact .tail _ (invariant.files_written l (by simpa [IndexState.write, same] using h))
    · exact current ▸ invariant.current_exists
    · exact current ▸ invariant.current_well_formed
    · exact current ▸ invariant.extracts_known
  | commit writer _ _ base next new commit swapped =>
    have next_valid := fun context =>
      commit_keeps_valid invariant.table_in_history invariant.snapshots_unchanged commit swapped context
        (invariant.valid context)
    obtain ⟨base_is_current, rfl⟩ := swap_some swapped
    refine ⟨invariant.snapshot_ids_unique, invariant.table_in_history, invariant.snapshots_unchanged,
      invariant.files_written, fun _ => ?_,
      fun metadata hm => ?_, fun metadata hm extract he => ?_, next_valid⟩
    · exact Option.isSome_iff_exists.mpr ⟨new, commit.written⟩
    · exact Option.some.inj (commit.written.symm.trans hm) ▸ commit.well_formed
    obtain rfl := Option.some.inj (commit.written.symm.trans hm)
    refine ⟨?_, List.mem_append_left _ (List.mem_map_of_mem he)⟩
    have known_if_new {schemas : List Schema}
        (added : system.index.ValidNewExtract writer system.history schemas new extract) :
        extract.sourceTableSnapshotId ∈ system.snapshotIds := by
      obtain ⟨past, hp, snapshot, hs, _, _, _, indexes⟩ := added.correct
      exact indexes.snapshot_id ▸ List.mem_flatMap.mpr ⟨past, hp, List.mem_map_of_mem hs⟩
    cases base with
    | none => exact known_if_new ((commit.create rfl).2 extract he)
    | some location =>
      obtain ⟨old, file, _, added, _⟩ := commit.update location rfl
      by_cases was_there : extract ∈ old.extracts
      · exact (invariant.extracts_known old (by simp [IndexState.currentMetadata?, base_is_current, file]) extract
          was_there).1
      · exact known_if_new (added extract he was_there)
  | delete _ location unreferenced =>
    have current := currentMetadata_delete unreferenced
    refine ⟨invariant.snapshot_ids_unique, invariant.table_in_history, invariant.snapshots_unchanged,
      fun l h => invariant.files_written l ?_,
      ?_, ?_, ?_, fun context => delete_keeps_valid context _ _ location unreferenced (invariant.valid context)⟩
    · by_cases same : l = location
      · simp [IndexState.delete, same] at h
      · simpa [IndexState.delete, same] using h
    · exact current ▸ invariant.current_exists
    · exact current ▸ invariant.current_well_formed
    · exact current ▸ invariant.extracts_known

theorem reachable_invariant {system : System Expr} (reachable : System.Reachable system) : system.Invariant := by
  induction reachable with
  | initial table unique =>
    refine ⟨unique, .head _, fun past hp old ho snapshot hs id => ?_, nofun, nofun, nofun, nofun,
      fun _ _ h => nomatch h⟩
    obtain rfl := List.mem_singleton.mp hp
    exact ⟨eq_of_nodup_map unique ho hs id, rfl⟩
  | @step system _ _ step invariant =>
    cases step with
    | index index step => exact index_step_keeps_invariant invariant step
    | table table change =>
      refine ⟨change.snapshot_ids_unique, .head _, fun past hp old ho snapshot hs id => ?_, invariant.files_written,
        invariant.current_exists, invariant.current_well_formed,
        fun metadata hm extract he => (invariant.extracts_known metadata hm extract he).imp_left fun known => ?_,
        fun context => table_change_keeps_valid context system table change (invariant.valid context)
          fun metadata hm extract he => (invariant.extracts_known metadata hm extract he).1⟩
      · rcases List.mem_cons.mp hp with rfl | hp
        · exact ⟨eq_of_nodup_map change.snapshot_ids_unique ho hs id, rfl⟩
        · rcases change.snapshots_unchanged snapshot hs with ⟨was_there, same⟩ | new_id
          · obtain ⟨rfl, same'⟩ := invariant.snapshots_unchanged past hp old ho snapshot was_there id
            exact ⟨rfl, same.trans same'⟩
          · exact absurd (List.mem_flatMap.mpr ⟨past, hp, id ▸ List.mem_map_of_mem ho⟩) new_id
      · obtain ⟨past, hp, mem⟩ := List.mem_flatMap.mp known
        exact List.mem_flatMap.mpr ⟨past, .tail _ hp, mem⟩

/-- No sequence of valid commits, file deletions, and table changes makes an index invalid. In every reachable state,
every extract is a correct index of its snapshot, for every reader. -/
theorem reachable_valid {system : System Expr} (reachable : System.Reachable system) (reader : Context Expr) :
    system.index.Valid reader system.table :=
  (reachable_invariant reachable).valid reader

open Classical in
/-- In every reachable state, a lookup in any extract of a table snapshot returns exactly the index entries of the live
rows with the key. -/
theorem reachable_lookup_exact [LawfulExpressionLanguage Expr] {system : System Expr}
    (reachable : System.Reachable system) (reader : Context Expr) {metadata : IndexMetadata Expr}
    (current : metadata ∈ system.index.currentMetadata?) {snapshot : Snapshot} (hs : snapshot ∈ system.table.snapshots)
    {extract : Extract} (he : extract ∈ metadata.extractsFor snapshot.snapshotId) :
    ∃ data, readExtract reader metadata system.index.files extract = some data ∧
      ∀ key, ∃ live, indexEntries? system.table metadata data.schema snapshot = some live ∧
        (data.lookup reader metadata key).Perm
          (live.filter fun entry => orderingKey? reader metadata data.schema entry = some key) := by
  obtain ⟨location, hc, file⟩ := Option.bind_eq_some_iff.mp current
  obtain ⟨metadata', file', wf, _, extracts⟩ := reachable_valid reachable reader location hc
  obtain rfl := Option.some.inj (file.symm.trans file')
  obtain ⟨mem, id⟩ := List.mem_filter.mp he
  obtain ⟨data, read, valid, indexes⟩ := (extracts extract mem).2 snapshot hs (by simpa using (beq_iff_eq.mp id).symm)
  exact ⟨data, read, fun key => lookup_exact wf read valid indexes reader key⟩

/-! ## Extract IDs -/

theorem reachable_of_steps {system system' : System Expr} (reachable : System.Reachable system)
    (steps : System.Steps system system') : System.Reachable system' := by
  induction steps with
  | refl => exact reachable
  | step _ step ih => exact .step ih step

/-- An extract ID always identifies the same extract, no matter how many steps are in between and whether the extract
was removed. A reader can therefore cache what it knows about an extract by its ID. -/
theorem extract_id_identifies_extract {system system' : System Expr} (reachable : System.Reachable system)
    (steps : System.Steps system system') {metadata metadata' : IndexMetadata Expr}
    (current : metadata ∈ system.index.currentMetadata?) (current' : metadata' ∈ system'.index.currentMetadata?)
    {extract extract' : Extract} (he : extract ∈ metadata.extracts) (he' : extract' ∈ metadata'.extracts)
    (same_id : extract'.extractId = extract.extractId) : extract' = extract := by
  suffices extract.extractId ∈ system'.index.extractIds ∧ ∀ m ∈ system'.index.currentMetadata?, ∀ x ∈ m.extracts,
      x.extractId = extract.extractId → x = extract from this.2 metadata' current' extract' he' same_id
  clear current' he' same_id
  induction steps with
  | refl =>
    have invariant := reachable_invariant reachable
    refine ⟨(invariant.extracts_known metadata current extract he).2, fun m hm x hx same_id => ?_⟩
    obtain rfl := Option.some.inj (current.symm.trans hm)
    exact eq_of_nodup_map (invariant.current_well_formed _ hm).extract_ids_unique hx he same_id
  | step steps step ih =>
    have invariant := reachable_invariant (reachable_of_steps reachable steps)
    cases step with
    | table => exact ih
    | index _ step =>
      cases step with
      | write _ location file unused =>
        have new := new_location_is_empty invariant unused
        exact ⟨ih.1, currentMetadata_write file new invariant.current_exists ▸ ih.2⟩
      | delete _ _ unreferenced => exact ⟨ih.1, currentMetadata_delete unreferenced ▸ ih.2⟩
      | commit _ _ _ _ _ new commit swapped =>
        obtain ⟨_, rfl⟩ := swap_some swapped
        refine ⟨List.mem_append_right _ ih.1, fun m hm x hx same_id => ?_⟩
        obtain rfl := Option.some.inj (commit.written.symm.trans hm)
        obtain ⟨old, ho, was_there⟩ := commit.extract_ids_not_reused x hx (same_id ▸ ih.1)
        exact ih.2 old ho x was_there same_id

end Iceberg.Index
