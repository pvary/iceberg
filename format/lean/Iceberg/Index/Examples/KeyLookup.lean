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

import Iceberg.Index.Proofs.Commits
import Iceberg.Index.Proofs.Evolution
import Iceberg.Index.Proofs.Writer
import Std.Data.String.ToNat

/-!
# Example: Key Lookup Index (Appendix C)

The example of `index-spec.md`, Appendix C, and proofs that it follows the specification:

* The bucket hash has the test value of `spec.md`: `hashLong_test_value`.
* The three index metadata files are well-formed: `metadata1_wellFormed`, `metadata2_wellFormed`,
  `metadata3_wellFormed`.
* Region file locations can be relative to the index `location`: `relative_location_follows_index`.
* Both extracts are correct indexes of their snapshots: `extract1_correct`, `extract2_correct`.
* The writer of `Writer.lean` creates exactly the files of the first extract: `writer_creates_extract1`. The conditions
  for it hold: `choices1_valid`, `snapshot1_indexable`.
* The index can be created, also if its snapshot expires before the commit: `created_reachable`,
  `created_after_expiration_reachable`. It can be refreshed, and reduced to its second extract, while snapshots are
  added to the table and expire: `refreshed_reachable`, `dropped_reachable`. A stale commit is rejected:
  `refreshed_rejects_stale_commit`.
* The files of the first extract can be deleted after it is dropped, but not before: `region1_referenced_before_drop`,
  `cleaned_reachable`. The index is still valid: `cleaned_valid`.
* A lookup of `user_id = 55310` reads one region file and finds one row: `lookup_reads_region1`, `lookup_result`. A
  lookup of a missing row finds nothing: `missing_row_after_last_region`, `missing_row_in_region`.
* A batch lookup reads a region file only once: `batch_lookup_reads_region1_once`. Two readers can split the index by
  bucket: `readers_split_index`.
* Every lookup returns exactly the matching rows: `lookups_are_exact`.

The `(uuid)` part of file names is omitted. The specification does not list the rows of `region-00002.parquet`, so its
first row is an arbitrary row that fits.
-/

namespace Iceberg.Index.KeyLookup

/-! ## Expressions

The example needs only `bucket(N, field)` for `long` values. -/

inductive Expr where
  | bucket (numBuckets : Nat) (field : FieldId)

def rotateLeft (x bits : Nat) : Nat := (x <<< bits ||| x >>> (32 - bits)) % 2 ^ 32

def hashStep (hash word : Nat) : Nat :=
  let k := rotateLeft (word * 0xcc9e2d51 % 2 ^ 32) 15 * 0x1b873593 % 2 ^ 32
  (rotateLeft (hash ^^^ k) 13 * 5 + 0xe6546b64) % 2 ^ 32

/-- The 32-bit Murmur3 hash, x86 variant, of an 8-byte little-endian `long`. -/
def hashLong (value : Int) : Nat :=
  let bits := (value % 2 ^ 64).toNat
  let h := hashStep (hashStep 0 (bits % 2 ^ 32)) (bits / 2 ^ 32) ^^^ 8
  let h := (h ^^^ h >>> 16) * 0x85ebca6b % 2 ^ 32
  let h := (h ^^^ h >>> 13) * 0xc2b2ae35 % 2 ^ 32
  h ^^^ h >>> 16

/-- The hash value that `spec.md`, Appendix B, gives for `34`. -/
theorem hashLong_test_value : hashLong 34 = 2017239379 := by decide

instance : ExpressionLanguage Expr where
  Context := Unit
  references | .bucket _ field => [.id field]
  resultType schema | .bucket _ field => (schema.singleValuedField? field).map fun _ => .primitive .int
  evaluate _ _ | .bucket numBuckets field, values => (values field).bind fun
    | .integral value => some (.integral (hashLong value % 2 ^ 31 % numBuckets : Nat))
    | .null => some .null
    | _ => none

instance : LawfulExpressionLanguage Expr where
  evaluate_admits _ schema expr values type v result_type value := by
    obtain ⟨numBuckets, field⟩ := expr
    simp only [ExpressionLanguage.resultType, Option.map_eq_some_iff] at result_type
    obtain ⟨_, _, rfl⟩ := result_type
    simp only [ExpressionLanguage.evaluate, Option.bind_eq_some_iff] at value
    obtain ⟨argument, _, value⟩ := value
    split at value
    · rename_i x _
      obtain rfl := Option.some.inj value
      have bound : hashLong x % 2 ^ 31 % numBuckets < 2 ^ 31 :=
        Nat.lt_of_le_of_lt (Nat.mod_le _ _) (Nat.mod_lt _ (by decide))
      simp only [IcebergType.admits, PrimitiveType.admits, fitsInt, Bool.and_eq_true, decide_eq_true_eq]
      omega
    · obtain rfl := Option.some.inj value
      rfl
    · cases value

/-! ## Source table -/

def eventsSchema : Schema := { schemaId := 0, fields := [⟨1, "user_id", true, .primitive .long⟩] }

def dataFile0 : Location := "s3://bucket/warehouse/default.db/events/data/00000-0.parquet"

def dataFile1 : Location := "s3://bucket/warehouse/default.db/events/data/00001-0.parquet"

def dataFile2 : Location := "s3://bucket/warehouse/default.db/events/data/00002-0.parquet"

def row (userId : Int) (file : Location) (pos : Int) : Row
  | 1 => .integral userId
  | 2147483646 => .string file
  | 2147483645 => .integral pos
  | _ => .null

def snapshot1 : Snapshot :=
  { snapshotId := 3055729675574597004, schemaId := some 0, keyId := none
    liveRows := [row 84721 dataFile0 14, row 55310 dataFile0 92, row 12094 dataFile1 3, row 3277 dataFile1 8,
      row 20311 dataFile1 20] }

def snapshot2 : Snapshot :=
  { snapshotId := 5459876531255530170, schemaId := some 0, keyId := none
    liveRows := snapshot1.liveRows ++ [row 71025 dataFile2 5, row 40318 dataFile2 22] }

def events (snapshots : List Snapshot) : Table :=
  { tableUuid := "fb072c92-a02b-11e9-ae9c-1bb7bc9eca94", schemas := [eventsSchema], snapshots }

/-! ## Index files -/

def indexLocation : Location := "s3://bucket/warehouse/default.db/events/index/bucket_index"

def regionPath1 : Location := indexLocation ++ "/data/region-00001.parquet"

def regionPath2 : Location := indexLocation ++ "/data/region-00002.parquet"

def regionPath3 : Location := indexLocation ++ "/data/region-00003.parquet"

def trackingPath1 : Location := indexLocation ++ "/metadata/tracking-00001.parquet"

def trackingPath2 : Location := indexLocation ++ "/metadata/tracking-00002.parquet"

def metadataPath1 : Location := indexLocation ++ "/metadata/00001.metadata.json"

def metadataPath2 : Location := indexLocation ++ "/metadata/00002.metadata.json"

def metadataPath3 : Location := indexLocation ++ "/metadata/00003.metadata.json"

def extractSchema : Schema :=
  { schemaId := 0
    fields := [⟨1, "user_id", true, .primitive .long⟩, ⟨2, "file", true, .primitive .string⟩,
      ⟨3, "pos", true, .primitive .long⟩] }

def entry (userId : Int) (file : Location) (pos : Int) : IndexEntry := [.integral userId, .string file, .integral pos]

def key (bucket userId : Int) : OrderingKey := [.integral bucket, .integral userId]

def regionFile (entries : List IndexEntry) (sizeInBytes : Nat) : RegionFile :=
  { format := .parquet, schema := extractSchema, entries, sizeInBytes, encrypted := false }

def regionFile1 : RegionFile :=
  regionFile [entry 12094 dataFile1 3, entry 55310 dataFile0 92, entry 84721 dataFile0 14] 1160

def regionFile2 : RegionFile := regionFile [entry 20311 dataFile1 20, entry 3277 dataFile1 8] 1024

def regionFile3 : RegionFile :=
  regionFile [entry 40318 dataFile2 22, entry 12094 dataFile1 3, entry 71025 dataFile2 5, entry 55310 dataFile0 92,
    entry 84721 dataFile0 14] 1480

def tracked (filePath : Location) (recordCount fileSizeInBytes : Nat) (maxOrderingKey : OrderingKey) :
    TrackingFileEntry :=
  { filePath, fileFormat := .parquet, maxOrderingKey, recordCount, fileSizeInBytes, contentStats := none,
    keyMetadata := none }

def tracked1 : TrackingFileEntry := tracked regionPath1 3 1160 (key 242 84721)

def tracked2 : TrackingFileEntry := tracked regionPath2 2 1024 (key 244 3277)

def tracked3 : TrackingFileEntry := tracked regionPath3 5 1480 (key 242 84721)

def trackingFile1 : TrackingFile := { entries := [tracked1, tracked2], sizeInBytes := 4382, encrypted := false }

def trackingFile2 : TrackingFile := { entries := [tracked3, tracked2], sizeInBytes := 4417, encrypted := false }

def extract1 : Extract :=
  { extractId := 8744736658442914487, sourceTableSnapshotId := 3055729675574597004, extractSchemaId := 0
    timestampMs := 1573518431292, trackingFile := trackingPath1, trackingFileSizeInBytes := 4382
    properties := [], keyId := none }

def extract2 : Extract :=
  { extractId := 6574117201097113750, sourceTableSnapshotId := 5459876531255530170, extractSchemaId := 0
    timestampMs := 1573518981593, trackingFile := trackingPath2, trackingFileSizeInBytes := 4417
    properties := [], keyId := none }

/-- An index metadata file. The index definition is the same in all of them. -/
def metadata (lastUpdatedMs : Int) (extracts : List Extract) (metadataLog : List MetadataLogEntry) :
    IndexMetadata Expr :=
  { formatVersion := 1
    indexUuid := "9c12d441-03fe-4693-9a96-a0705ddf69c1"
    tableUuid := "fb072c92-a02b-11e9-ae9c-1bb7bc9eca94"
    location := indexLocation
    lastUpdatedMs
    indexType := "scalar"
    identityFields := [⟨1, 1⟩, ⟨2147483646, 2⟩, ⟨2147483645, 3⟩]
    schemas := [extractSchema]
    statsFields := [{ fieldId := 4, type := .exprValue, dataType := .primitive .int, expr := .bucket 256 1 }]
    orderingKey := [4, 1]
    properties := []
    extracts
    metadataLog
    encryptionKeys := [] }

def metadata1 : IndexMetadata Expr := metadata 1573518431292 [extract1] []

def metadata2 : IndexMetadata Expr := metadata 1573518981593 [extract1, extract2] [⟨metadataPath1, 1573518431292⟩]

def metadata3 : IndexMetadata Expr :=
  metadata 1573519505104 [extract2] [⟨metadataPath1, 1573518431292⟩, ⟨metadataPath2, 1573518981593⟩]

/-! ## Index metadata is well-formed -/

theorem metadata_wellFormed (lastUpdatedMs : Int) (extracts : List Extract) (metadataLog : List MetadataLogEntry)
    (ids_unique : (extracts.map (·.extractId)).Nodup)
    (extracts_plain : ∀ extract ∈ extracts, extract.extractSchemaId = 0 ∧ extract.keyId = none) :
    (metadata lastUpdatedMs extracts metadataLog).WellFormed := by
  constructor
  case location_absolute => show isAbsolute indexLocation = true; decide
  case index_type => exact ⟨.scalar, rfl⟩
  case source_ids_indexable =>
    intro identity h
    simp only [metadata, List.mem_cons, List.not_mem_nil, or_false] at h
    rcases h with rfl | rfl | rfl <;> decide
  case schemas_well_formed =>
    intro schema h
    simp only [metadata, List.mem_singleton] at h
    subst h
    constructor <;> simp [extractSchema, Schema.allFields, structFields, IcebergType.nestedFields, maxFieldId]
  case columns_are_identity_columns =>
    intro schema hs
    simp only [metadata, List.mem_singleton] at hs
    subst hs
    exact .refl [1, 2, 3]
  case stats_result_type_widens_to_data_type =>
    intro field hf schema hs
    simp only [metadata, List.mem_singleton] at hf hs
    subst hf hs
    exact ⟨_, rfl, .inl rfl⟩
  case stats_expr_pure =>
    intro field hf _ _ schema values values' same
    simp only [metadata, List.mem_singleton] at hf
    subst hf
    simp only [ExpressionLanguage.evaluate, same 1 (.head _)]
  case stats_expr_references =>
    intro field hf reference hr
    simp only [metadata, List.mem_singleton] at hf
    subst hf
    simp only [ExpressionLanguage.references, List.mem_singleton] at hr
    refine ⟨1, hr, fun schema hs => ?_⟩
    simp only [metadata, List.mem_singleton] at hs
    subst hs; rfl
  case ordering_key_primitive =>
    intro id hi schema hs
    simp only [metadata, List.mem_cons, List.not_mem_nil, or_false] at hi hs
    subst hs
    rcases hi with rfl | rfl
    · exact ⟨.int, rfl, rfl⟩
    · exact ⟨.long, rfl, rfl⟩
  case extract_ids_unique => exact ids_unique
  case extract_schema_exists => intro extract h; simp [metadata, extractSchema, (extracts_plain extract h).1]
  case extract_key_exists => intro extract h; simp [(extracts_plain extract h).2]
  all_goals first
    | rfl
    | simp [metadata, extractSchema, Schema.allFields, structFields, IcebergType.nestedFields, maxFieldId]

theorem metadata1_wellFormed : metadata1.WellFormed := metadata_wellFormed _ _ _ (by decide) (by decide)

theorem metadata2_wellFormed : metadata2.WellFormed := metadata_wellFormed _ _ _ (by decide) (by decide)

theorem metadata3_wellFormed : metadata3.WellFormed := metadata_wellFormed _ _ _ (by decide) (by decide)

/-! ## Relative locations -/

/-- The tracking file could also store the location of the first region file relative to the index. -/
def relativeTracked1 : TrackingFileEntry := { tracked1 with filePath := "data/region-00001.parquet" }

/-- The relative location resolves to the same file. If the index is moved, it resolves to the moved file, but the
absolute location still resolves to the original one. -/
theorem relative_location_follows_index :
    let moved := { metadata1 with location := "s3://other/bucket_index" }
    metadata1.regionLocation relativeTracked1 = regionPath1 ∧
      moved.regionLocation relativeTracked1 = "s3://other/bucket_index/data/region-00001.parquet" ∧
        moved.regionLocation tracked1 = regionPath1 := by decide

/-! ## Extracts are correct -/

def region (tracked : TrackingFileEntry) (file : RegionFile) (keys : List OrderingKey) : Region :=
  { tracked, file, entries := file.entries, keys }

def region1 : Region := region tracked1 regionFile1 [key 178 12094, key 240 55310, key 242 84721]

def region2 : Region := region tracked2 regionFile2 [key 243 20311, key 244 3277]

def region3 : Region :=
  region tracked3 regionFile3 [key 148 40318, key 178 12094, key 215 71025, key 240 55310, key 242 84721]

def data1 : ExtractData := { schema := extractSchema, tracking := trackingFile1, regions := [region1, region2] }

def data2 : ExtractData := { schema := extractSchema, tracking := trackingFile2, regions := [region3, region2] }

theorem eq_of_mem_zip_self {α : Type} (l : List α) : ∀ pair ∈ l.zip l, pair.1 = pair.2 := by
  induction l with
  | nil => simp
  | cons a l ih =>
    intro pair h
    rcases List.mem_cons.mp h with rfl | h
    · rfl
    · exact ih pair h

theorem promote_int_self (value : Value) :
    (IcebergType.primitive .int).promote (.primitive .int) value = some value := by
  cases value <;> simp [IcebergType.promote, PrimitiveType.promote]

variable (lastUpdatedMs : Int) (extracts : List Extract) (metadataLog : List MetadataLogEntry)

theorem region_valid (tracked : TrackingFileEntry) (entries : List IndexEntry) (size : Nat) (keys : List OrderingKey)
    (format : tracked.fileFormat = .parquet)
    (count : tracked.recordCount = entries.length) (file_size : tracked.fileSizeInBytes = size)
    (no_stats : tracked.contentStats = none) (conform : ∀ e ∈ entries, fieldsAdmit extractSchema.fields e)
    (ordered : keys.Pairwise fun a b => keyLE a b) (max : keys.getLast? = some tracked.maxOrderingKey) :
    (region tracked (regionFile entries size) keys).Valid () (metadata lastUpdatedMs extracts metadataLog)
      extractSchema where
  file_format := format
  record_count := count
  file_size := file_size
  schema_evolves := schemaEvolvesTo_refl _
  ordering_key_values_unchanged := by
    intro field hf _ pair hp
    simp only [metadata, List.mem_singleton] at hf
    subst hf
    rw [← eq_of_mem_zip_self entries pair hp]
    have type : (metadata lastUpdatedMs extracts metadataLog).fieldType? extractSchema 4 = some (.primitive .int) := rfl
    simp only [promotedFieldValue?, region, regionFile, type, Option.bind_eq_bind, Option.bind_some]
    cases fieldValue? () (metadata lastUpdatedMs extracts metadataLog) extractSchema pair.1 4 <;>
      simp [promote_int_self]
  file_entries_conform := conform
  entries_conform := conform
  entries_ordered := ordered
  max_ordering_key := max
  stats_unique := by simp [region, no_stats]
  stats_fields_exist := by simp [region, no_stats]
  stats_type := by simp [region, no_stats]
  stats_have_values := by simp [region, no_stats]
  stats_describe_entries := by simp [region, no_stats]

theorem matchesSource :
    MatchesSource (metadata lastUpdatedMs extracts metadataLog).identityFields eventsSchema extractSchema := by
  intro column h
  simp only [extractSchema, List.mem_cons, List.not_mem_nil, or_false] at h
  rcases h with rfl | rfl | rfl
  · exact ⟨by decide, rfl⟩
  · exact ⟨⟨2147483646, "_file", some .string⟩, by decide, rfl, rfl, rfl⟩
  · exact ⟨⟨2147483645, "_pos", some .long⟩, by decide, rfl, rfl, rfl⟩

theorem data1_valid : data1.Valid () (metadata lastUpdatedMs extracts metadataLog) extract1 where
  tracking_file_size := rfl
  regions_valid := by
    intro r h
    simp only [data1, List.mem_cons, List.not_mem_nil, or_false] at h
    rcases h with rfl | rfl
    · exact region_valid _ _ _ _ _ _ _ rfl rfl rfl rfl (by decide) (by decide) rfl
    · exact region_valid _ _ _ _ _ _ _ rfl rfl rfl rfl (by decide) (by decide) rfl
  tracking_entries_ordered := by show trackingFile1.entries.Pairwise _; decide
  regions_disjoint := by decide

theorem data2_valid : data2.Valid () (metadata lastUpdatedMs extracts metadataLog) extract2 where
  tracking_file_size := rfl
  regions_valid := by
    intro r h
    simp only [data2, List.mem_cons, List.not_mem_nil, or_false] at h
    rcases h with rfl | rfl
    · exact region_valid _ _ _ _ _ _ _ rfl rfl rfl rfl (by decide) (by decide) rfl
    · exact region_valid _ _ _ _ _ _ _ rfl rfl rfl rfl (by decide) (by decide) rfl
  tracking_entries_ordered := by show trackingFile2.entries.Pairwise _; decide
  regions_disjoint := by decide

/-- The first extract is a correct index of the first snapshot, in any storage that has its files. -/
theorem extract1_correct (snapshots : List Snapshot) (files : Files Expr)
    (read : readExtract () (metadata lastUpdatedMs extracts metadataLog) files extract1 = some data1) :
    extract1.Correct () (events snapshots) (metadata lastUpdatedMs extracts metadataLog) files snapshot1 := by
  refine ⟨data1, read, data1_valid _ _ _, rfl, ⟨eventsSchema, rfl, matchesSource _ _ _⟩, ?_, ?_, nofun, nofun⟩
  · show ∀ identity ∈ metadata1.identityFields, _
    decide
  · refine ⟨[entry 84721 dataFile0 14, entry 55310 dataFile0 92, entry 12094 dataFile1 3, entry 3277 dataFile1 8,
      entry 20311 dataFile1 20], rfl, ?_⟩
    have perm {α : Type} (a b c d e : α) : [a, b, c, d, e].Perm [c, b, a, e, d] := by
      classical
      rw [List.perm_iff_count]
      intro x
      simp only [List.count_cons, List.count_nil]
      omega
    exact perm _ _ _ _ _

/-- The second extract is a correct index of the second snapshot, in any storage that has its files. -/
theorem extract2_correct (snapshots : List Snapshot) (files : Files Expr)
    (read : readExtract () (metadata lastUpdatedMs extracts metadataLog) files extract2 = some data2) :
    extract2.Correct () (events snapshots) (metadata lastUpdatedMs extracts metadataLog) files snapshot2 := by
  refine ⟨data2, read, data2_valid _ _ _, rfl, ⟨eventsSchema, rfl, matchesSource _ _ _⟩, ?_, ?_, nofun, nofun⟩
  · show ∀ identity ∈ metadata1.identityFields, _
    decide
  · refine ⟨[entry 84721 dataFile0 14, entry 55310 dataFile0 92, entry 12094 dataFile1 3, entry 3277 dataFile1 8,
      entry 20311 dataFile1 20, entry 71025 dataFile2 5, entry 40318 dataFile2 22], rfl, ?_⟩
    have perm {α : Type} (a b c d e f g : α) : [a, b, c, d, e, f, g].Perm [e, d, b, g, f, c, a] := by
      classical
      rw [List.perm_iff_count]
      intro x
      simp only [List.count_cons, List.count_nil]
      omega
    exact perm _ _ _ _ _ _ _

/-! ## Writing the first extract -/

/-- The choices of the writer of the first extract. A new region file starts after three index entries. -/
def choices1 : WriterChoices :=
  { extractId := extract1.extractId
    timestampMs := extract1.timestampMs
    format := .parquet
    targetRecordCount := 3
    trackingFile := trackingPath1
    regionFile := fun position => indexLocation ++ "/data/region-0000" ++ toString (position + 1) ++ ".parquet"
    keyId := none
    keyMetadata := []
    regionFileSize := fun entries => if entries.length = 3 then 1160 else 1024
    trackingFileSize := fun _ => 4382 }

/-- The writer creates exactly the files of the first extract. -/
theorem writer_creates_extract1 : writeExtract () (events [snapshot1]) metadata1 extractSchema choices1 snapshot1 =
    some { extract := extract1, tracking := trackingFile1
           regions := [(tracked1, regionFile1), (tracked2, regionFile2)] } := by
  have split : writeExtract () (events [snapshot1]) metadata1 extractSchema choices1 snapshot1 =
      some (writeFiles choices1 extractSchema snapshot1
        [region1.keys.zip region1.entries, region2.keys.zip region2.entries]) := rfl
  have path1 : choices1.regionFile 0 = regionPath1 := by decide
  have path2 : choices1.regionFile 1 = regionPath2 := by decide
  simp only [split, writeFiles, writeRegion, List.zipIdx, List.map, path1, path2]
  rfl

theorem choices1_valid : choices1.Valid metadata1 snapshot1 := by
  have resolved (position : Nat) :
      resolve metadata1.location (choices1.regionFile position) = choices1.regionFile position := by
    have absolute : isAbsolute (choices1.regionFile position) := by
      simp only [choices1, indexLocation, isAbsolute, String.toList_append]
      rfl
    simp [resolve, absolute]
  constructor
  case region_files_unique =>
    intro i j same
    rw [resolved, resolved] at same
    simp only [choices1, String.append_assoc, String.append_right_inj, String.append_left_inj] at same
    exact Nat.succ.inj (Nat.repr_injective same)
  case tracking_file_unique =>
    intro position same
    have path : resolve metadata1.location choices1.trackingFile = trackingPath1 := by decide
    have same := congrArg String.toList (path ▸ resolved position ▸ same)
    simp [choices1, trackingPath1, indexLocation, String.toList_append] at same
  case encrypted => nofun

/-- The first snapshot meets the conditions of `writer_creates_correct_extract`. -/
theorem snapshot1_indexable : Indexable () (events [snapshot1]) metadata1 extractSchema snapshot1 ∧
    ∀ row ∈ snapshot1.liveRows, row.Conforms eventsSchema := by
  refine ⟨⟨⟨eventsSchema, rfl, matchesSource _ _ _⟩, ?_, fun entries map e mem field hf _ => ?_⟩, fun row h => ?_⟩
  · show ∀ identity ∈ metadata1.identityFields, _
    decide
  · obtain rfl := List.mem_singleton.mp hf
    obtain rfl : [entry 84721 dataFile0 14, entry 55310 dataFile0 92, entry 12094 dataFile1 3, entry 3277 dataFile1 8,
      entry 20311 dataFile1 20] = entries := Option.some.inj map
    simp only [List.mem_cons, List.not_mem_nil, or_false] at mem
    rcases mem with rfl | rfl | rfl | rfl | rfl <;> rfl
  · simp only [snapshot1, List.mem_cons, List.not_mem_nil, or_false] at h
    rcases h with rfl | rfl | rfl | rfl | rfl <;> exact ⟨⟨by decide, trivial, trivial⟩, by decide⟩

/-! ## The lifecycle of the index -/

/-- The writer has written the files of the first extract. -/
def built : IndexState Expr :=
  (((IndexState.initial.write regionPath1 (.region regionFile1)).write regionPath2 (.region regionFile2)).write
    trackingPath1 (.tracking trackingFile1)).write metadataPath1 (.metadata metadata1)

/-- The index is created with the first extract. -/
def created : IndexState Expr :=
  { built with
    current := some metadataPath1, committed := [metadataPath1], extractIds := [extract1.extractId] }

/-- Maintenance has written the files of the second extract. `region-00002.parquet` is reused. -/
def maintained : IndexState Expr :=
  ((created.write regionPath3 (.region regionFile3)).write trackingPath2 (.tracking trackingFile2)).write
    metadataPath2 (.metadata metadata2)

/-- The index has both extracts. -/
def refreshed : IndexState Expr :=
  { maintained with
    current := some metadataPath2, committed := [metadataPath2, metadataPath1]
    extractIds := [extract1.extractId, extract2.extractId, extract1.extractId] }

/-- Maintenance has written index metadata without the first extract. -/
def reduced : IndexState Expr := refreshed.write metadataPath3 (.metadata metadata3)

/-- The first extract is dropped. -/
def dropped : IndexState Expr :=
  { reduced with
    current := some metadataPath3, committed := [metadataPath3, metadataPath2, metadataPath1]
    extractIds := [extract2.extractId, extract1.extractId, extract2.extractId, extract1.extractId] }

/-- The files that only the first extract referenced are deleted. -/
def cleaned : IndexState Expr := (dropped.delete trackingPath1).delete regionPath1

theorem definition_unchanged (old new : IndexMetadata Expr) (location : Location)
    (old_eq : old = metadata old.lastUpdatedMs old.extracts old.metadataLog)
    (new_eq : new = metadata new.lastUpdatedMs new.extracts new.metadataLog)
    (extracts_unchanged : ∀ extract ∈ new.extracts, ∀ previous ∈ old.extracts,
      extract.extractId = previous.extractId → extract = previous)
    (log : new.metadataLog = old.metadataLog ++ [old.logEntry location]) : ValidUpdate old new location := by
  rw [old_eq, new_eq] at *
  constructor
  case same_identity_fields => exact .refl _
  case same_stats_field_ids => exact .refl _
  case stats_fields_evolve =>
    intro field hf evolved he _
    simp only [metadata, List.mem_singleton] at hf he
    subst hf he
    exact ⟨rfl, rfl, .inl rfl⟩
  case same_schema_fields =>
    intro schema hs other ho
    obtain rfl := List.mem_singleton.mp hs
    obtain rfl := List.mem_singleton.mp ho
    exact ⟨rfl, rfl, trivial, rfl, rfl, trivial, rfl, rfl, trivial, trivial⟩
  case referenced_schemas_kept => intro schema h _; exact h
  case extracts_unchanged => exact extracts_unchanged
  case metadata_log => exact .inl (log ▸ List.suffix_refl _)
  case metadata_log_limited => intro max h; cases h
  all_goals rfl

/-- The refresh is a valid update of the index metadata. -/
theorem refresh_valid : ValidUpdate metadata1 metadata2 metadataPath1 :=
  definition_unchanged _ _ _ rfl rfl (by decide) rfl

/-- Dropping the first extract is a valid update of the index metadata. -/
theorem drop_valid : ValidUpdate metadata2 metadata3 metadataPath2 :=
  definition_unchanged _ _ _ rfl rfl (by decide) rfl

/-- The first extract is correct when the index is created. -/
theorem extract1_correct_when_created : extract1.Correct () (events [snapshot1]) metadata1 built.files snapshot1 :=
  extract1_correct _ _ _ _ _ rfl

/-- The table versions of the example: every version has the snapshots that are not expired. -/
def history1 : List Table := [events [snapshot1]]

def history2 : List Table := events [snapshot1, snapshot2] :: history1

def history3 : List Table := events [snapshot2] :: history2

theorem same_table {snapshots : List (List Snapshot)} :
    ∀ table ∈ snapshots.map events, "fb072c92-a02b-11e9-ae9c-1bb7bc9eca94" = table.tableUuid := by
  intro table h
  obtain ⟨_, _, rfl⟩ := List.mem_map.mp h
  rfl

/-- The index can be created for every history of the table that has the first snapshot. -/
theorem create_valid {history : List Table} (had_snapshot1 : events [snapshot1] ∈ history)
    (uuid : ∀ table ∈ history, metadata1.tableUuid = table.tableUuid) :
    IndexState.ValidCommit () history built none metadataPath1 metadata1 := by
  refine ⟨rfl, by decide, metadata1_wellFormed, uuid, ?_, nofun, fun _ => ⟨rfl, ?_⟩, nofun⟩ <;> intro extract h <;>
    obtain rfl := List.mem_singleton.mp h
  · exact ⟨data1, rfl, data1_valid _ _ _⟩
  · exact ⟨⟨_, had_snapshot1, snapshot1, .head _, extract1_correct_when_created⟩, by simp⟩

theorem refresh_commit_valid : IndexState.ValidCommit () history2 maintained (some metadataPath1) metadataPath2
    metadata2 := by
  refine ⟨rfl, by decide, metadata2_wellFormed, same_table (snapshots := [[snapshot1, snapshot2], [snapshot1]]), ?_, ?_,
    nofun, fun location h => ?_⟩
  · intro extract h
    simp only [metadata2, metadata, List.mem_cons, List.not_mem_nil, or_false] at h
    rcases h with rfl | rfl
    · exact ⟨data1, rfl, data1_valid _ _ _⟩
    · exact ⟨data2, rfl, data2_valid _ _ _⟩
  · intro extract h used
    simp only [metadata2, metadata, List.mem_cons, List.not_mem_nil, or_false] at h
    rcases h with rfl | rfl
    · exact ⟨metadata1, rfl, .head _⟩
    · exact absurd used (by decide)
  · obtain rfl := Option.some.inj h
    refine ⟨metadata1, rfl, refresh_valid, fun extract h new => ?_, fun _ _ _ => ⟨rfl, fun _ _ _ _ => rfl⟩⟩
    simp only [metadata2, metadata, List.mem_cons, List.not_mem_nil, or_false] at h
    rcases h with rfl | rfl
    · exact absurd (List.mem_singleton.mpr rfl) new
    · exact ⟨⟨_, .head _, snapshot2, .tail _ (.head _), extract2_correct _ _ _ _ _ rfl⟩, fun h => absurd (by decide) h⟩

theorem drop_commit_valid :
    IndexState.ValidCommit () history3 reduced (some metadataPath2) metadataPath3 metadata3 := by
  refine ⟨rfl, by decide, metadata3_wellFormed,
    same_table (snapshots := [[snapshot2], [snapshot1, snapshot2], [snapshot1]]), ?_, ?_, nofun, fun location h => ?_⟩
  · intro extract h
    obtain rfl := List.mem_singleton.mp h
    exact ⟨data2, rfl, data2_valid _ _ _⟩
  · intro extract h _
    obtain rfl := List.mem_singleton.mp h
    exact ⟨metadata2, rfl, .tail _ (.head _)⟩
  · obtain rfl := Option.some.inj h
    refine ⟨metadata2, rfl, drop_valid, fun extract h new => ?_, fun _ _ _ => ⟨rfl, fun _ _ _ _ => rfl⟩⟩
    obtain rfl := List.mem_singleton.mp h
    exact absurd (.tail _ (.head _)) new

/-! ### The index and the table

The table starts with the first snapshot. New data adds the second snapshot, and later the first snapshot expires. -/

/-- The index is created while the table has only the first snapshot. -/
theorem created_reachable : System.Reachable ⟨events [snapshot1], history1, created⟩ := by
  refine .step (.step (.step (.step (.step (.initial (events [snapshot1]) (by decide))
    (.index _ _ (.write _ _ _ ?_))) (.index _ _ (.write _ _ _ ?_))) (.index _ _ (.write _ _ _ ?_)))
    (.index _ _ (.write _ _ _ ?_))) (.index _ _ (.commit () _ _ none metadataPath1 metadata1
      (create_valid (.head _) (same_table (snapshots := [[snapshot1]]))) rfl))
  all_goals decide

/-- The index can also be created if the first snapshot is replaced and expires after the writer read it. The extract is
for a snapshot that is no longer in the table, so no reader uses it. -/
theorem created_after_expiration_reachable :
    System.Reachable ⟨events [snapshot2], [events [snapshot2], events [snapshot1]], created⟩ := by
  refine .step (.step (.step (.step (.step (.step (.initial (events [snapshot1]) (by decide))
    (.index _ _ (.write _ _ _ ?_))) (.index _ _ (.write _ _ _ ?_))) (.index _ _ (.write _ _ _ ?_)))
    (.index _ _ (.write _ _ _ ?_))) (.table _ (events [snapshot2]) ⟨rfl, by decide, fun snapshot h => ?_⟩))
    (.index _ _ (.commit () _ _ none metadataPath1 metadata1
      (create_valid (.tail _ (.head _)) (same_table (snapshots := [[snapshot2], [snapshot1]]))) rfl))
  case refine_5 => obtain rfl := List.mem_singleton.mp h; exact .inr (by decide)
  all_goals decide

/-- New data is added to the table. The index lags behind, but its extract is still valid. -/
theorem appended_reachable : System.Reachable ⟨events [snapshot1, snapshot2], history2, created⟩ := by
  refine .step created_reachable (.table _ (events [snapshot1, snapshot2]) ⟨rfl, by decide, fun snapshot h => ?_⟩)
  simp only [events, List.mem_cons, List.not_mem_nil, or_false] at h
  rcases h with rfl | rfl
  · exact .inl ⟨.head _, rfl⟩
  · exact .inr (by decide)

/-- The index can be refreshed with the second extract, while the first one is kept. -/
theorem refreshed_reachable : System.Reachable ⟨events [snapshot1, snapshot2], history2, refreshed⟩ := by
  refine .step (.step (.step (.step appended_reachable
    (.index _ _ (.write _ _ _ ?_))) (.index _ _ (.write _ _ _ ?_))) (.index _ _ (.write _ _ _ ?_)))
    (.index _ _ (.commit () _ _ (some metadataPath1) metadataPath2 metadata2 refresh_commit_valid rfl))
  all_goals decide

/-- The first snapshot can expire while the index still has its extract. -/
theorem expired_reachable : System.Reachable ⟨events [snapshot2], history3, refreshed⟩ := by
  refine .step refreshed_reachable (.table _ (events [snapshot2]) ⟨rfl, by decide, fun snapshot h => ?_⟩)
  obtain rfl := List.mem_singleton.mp h
  exact .inl ⟨.tail _ (.head _), rfl⟩

/-- The first extract can be dropped. -/
theorem dropped_reachable : System.Reachable ⟨events [snapshot2], history3, dropped⟩ :=
  .step (.step expired_reachable (.index _ _ (.write _ _ _ (by decide))))
    (.index _ _ (.commit () _ _ (some metadataPath2) metadataPath3 metadata3 drop_commit_valid rfl))

/-- A commit that started from the first metadata file is rejected after the refresh. -/
theorem refreshed_rejects_stale_commit (next : Location) : refreshed.swap (some metadataPath1) next = none := by
  simp [IndexState.swap, refreshed, maintained, metadataPath1, metadataPath2, indexLocation]

/-! ## Reclaiming files -/

/-- `region-00001.parquet` must be retained while the first extract exists. -/
theorem region1_referenced_before_drop : refreshed.Referenced regionPath1 :=
  .inr ⟨metadata2, rfl, extract1, .head _, .inr ⟨trackingFile1, rfl, tracked1, .head _, rfl⟩⟩

theorem not_referenced_by_extract2 (state : IndexState Expr) (location : Location)
    (current : state.current = some metadataPath3) (file : state.files.metadata? metadataPath3 = some metadata3)
    (tracking : state.files.tracking? trackingPath2 = some trackingFile2)
    (other : location ∉ [metadataPath3, trackingPath2, regionPath3, regionPath2]) : ¬ state.Referenced location := by
  simp only [List.mem_cons, List.not_mem_nil, or_false, not_or] at other
  obtain ⟨not_metadata, not_tracking, not_region3, not_region2⟩ := other
  rintro (h | ⟨metadata, hm, extract, he, h | ⟨file', hf, entry, hen, h⟩⟩)
  · exact not_metadata (Option.some.inj (current ▸ h)).symm
  all_goals
    rw [IndexState.currentMetadata?, current, Option.bind_some, file] at hm
    obtain rfl := Option.some.inj hm
    obtain rfl := List.mem_singleton.mp he
  · exact not_tracking h
  · have path : metadata3.trackingLocation extract2 = trackingPath2 := by decide
    rw [path, tracking] at hf
    obtain rfl := Option.some.inj hf
    simp only [trackingFile2, List.mem_cons, List.not_mem_nil, or_false] at hen
    rcases hen with rfl | rfl
    · exact not_region3 h
    · exact not_region2 h

/-- The files that only the first extract referenced can be deleted after it is dropped. -/
theorem cleaned_reachable : System.Reachable ⟨events [snapshot2], history3, cleaned⟩ :=
  .step
    (.step dropped_reachable
      (.index _ _ (.delete _ _ (not_referenced_by_extract2 _ _ rfl rfl rfl (by decide)))))
    (.index _ _ (.delete _ _ (not_referenced_by_extract2 _ _ rfl rfl rfl (by decide))))

/-- The remaining files are retained. -/
theorem remaining_files_referenced :
    ∀ location ∈ [trackingPath2, regionPath2, regionPath3], cleaned.Referenced location := by
  intro location h
  simp only [List.mem_cons, List.not_mem_nil, or_false] at h
  rcases h with rfl | rfl | rfl
  · exact .inr ⟨metadata3, rfl, extract2, .head _, .inl (by decide)⟩
  · exact .inr ⟨metadata3, rfl, extract2, .head _, .inr ⟨trackingFile2, rfl, tracked2, .tail _ (.head _), rfl⟩⟩
  · exact .inr ⟨metadata3, rfl, extract2, .head _, .inr ⟨trackingFile2, rfl, tracked3, .head _, rfl⟩⟩

/-- After the first extract is dropped and its files are deleted, the index is valid. This follows from the general
theorem for every reachable state. -/
theorem cleaned_valid : cleaned.Valid () (events [snapshot2]) := reachable_valid cleaned_reachable ()

/-! ## Looking up `user_id = 55310` -/

/-- The ordering key of every index entry for the user. -/
theorem lookup_key (file : Location) (pos : Int) :
    orderingKey? () metadata1 extractSchema (entry 55310 file pos) = some (key 240 55310) := rfl

/-- The lookup reads `region-00001.parquet` of the first extract. -/
theorem lookup_reads_region1 : regionFor? data1.regions (key 240 55310) = some region1 := rfl

/-- The other region file has no matching index entry. -/
theorem region2_has_no_match : key 240 55310 ∉ region2.keys := by
  simp [region2, region, key]

/-- The region file has one matching index entry, which locates the source row. -/
theorem lookup_result : data1.lookup () metadata1 (key 240 55310) = [entry 55310 dataFile0 92] := rfl

/-- The lookup reads the rewritten `region-00003.parquet` of the second extract. -/
theorem lookup_reads_region3 : regionFor? data2.regions (key 240 55310) = some region3 := rfl

/-- A lookup of a key after the last region file reads no file and returns nothing. -/
theorem missing_row_after_last_region :
    regionFor? data1.regions (key 250 1) = none ∧ data1.lookup () metadata1 (key 250 1) = [] := ⟨rfl, rfl⟩

/-- A lookup of a missing key in the range of a region file reads the file and returns nothing. -/
theorem missing_row_in_region :
    regionFor? data1.regions (key 200 1) = some region1 ∧ data1.lookup () metadata1 (key 200 1) = [] := ⟨rfl, rfl⟩

/-- A batch lookup of two rows in the same region file and a missing row reads one region file. -/
theorem batch_lookup_reads_region1_once :
    let keys := [key 242 84721, key 250 1, key 240 55310]
    regionsForKeys keys none data1.regions = [region1] ∧
      data1.batchLookup () metadata1 keys = [entry 55310 dataFile0 92, entry 84721 dataFile0 14] := ⟨rfl, rfl⟩

/-- Two readers split the index by bucket: the first one handles the buckets before `200`. -/
def readerOf : OrderingKey → Nat
  | .integral bucket :: _ => if bucket < 200 then 0 else 1
  | _ => 1

def readerRange : Nat → KeyRange
  | 0 => { lower := none, upper := some [.integral 199] }
  | _ => { lower := some [.integral 200], upper := none }

/-- The first reader needs only the first region file. Each reader gets the index entries of its own buckets. -/
theorem readers_split_index :
    regionsInRange (readerRange 0) none data1.regions = [region1] ∧
      data1.scanShard () metadata1 readerOf readerRange 0 = [entry 12094 dataFile1 3] ∧
        data1.scanShard () metadata1 readerOf readerRange 1 =
          [entry 55310 dataFile0 92, entry 84721 dataFile0 14, entry 20311 dataFile1 20, entry 3277 dataFile1 8] :=
  ⟨rfl, rfl, rfl⟩

open Classical in
/-- Every lookup in the first extract returns exactly the live rows with the key. -/
theorem lookups_are_exact (key : OrderingKey) :
    ∃ live, indexEntries? (events [snapshot1]) metadata1 extractSchema snapshot1 = some live ∧
      (data1.lookup () metadata1 key).Perm
        (live.filter fun entry => orderingKey? () metadata1 extractSchema entry = some key) := by
  obtain ⟨data, read, valid, indexes⟩ := extract1_correct _ _ _ [snapshot1] created.files rfl
  obtain rfl : data1 = data := Option.some.inj read
  exact lookup_exact metadata1_wellFormed read valid indexes () key

end Iceberg.Index.KeyLookup
