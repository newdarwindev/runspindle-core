//! Core-owned immutable byte store and explicit authorized acceptance.
use crate::runtime::{valid_id, Binding};
use rusqlite::{
    params, Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{io::ErrorKind, path::Path, time::Duration};
pub const VERSION: &str = "runspindle.integration.v1";
pub const CAPACITY: u64 = 1024;
pub const MAX_BYTES: usize = 1_048_576;
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ArtifactRef {
    pub binding: Binding,
    pub artifact_id: String,
    pub artifact_revision: u64,
    pub sha256: String,
}
impl ArtifactRef {
    pub fn valid(&self) -> bool {
        self.binding.valid()
            && valid_id(&self.artifact_id)
            && self.artifact_revision > 0
            && self.sha256.len() == 64
            && self
                .sha256
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
    }
    pub(crate) fn key(&self) -> anyhow::Result<String> {
        Ok(serde_json::to_string(&(
            &self.binding,
            &self.artifact_id,
            self.artifact_revision,
        ))?)
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Validation {
    pub artifact: ArtifactRef,
    pub validator_revision: String,
    pub policy_revision: String,
    pub passed: bool,
}
impl Validation {
    pub fn valid(&self) -> bool {
        self.artifact.valid()
            && valid_id(&self.validator_revision)
            && self.policy_revision == self.artifact.binding.policy_revision
    }
    pub(crate) fn key(&self) -> anyhow::Result<String> {
        Ok(serde_json::to_string(&(
            &self.artifact,
            &self.validator_revision,
            &self.policy_revision,
        ))?)
    }
}
pub trait Validator {
    fn revision(&self) -> &str;
    fn validate(&self, artifact: &ArtifactRef, bytes: &[u8], policy_revision: &str) -> bool;
}
pub trait AcceptanceAuthority {
    fn verify(&self, validation: &Validation) -> bool;
}
pub struct Deny;
impl AcceptanceAuthority for Deny {
    fn verify(&self, _: &Validation) -> bool {
        false
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Accepted {
    pub validation: Validation,
}
impl Accepted {
    pub fn artifact(&self) -> &ArtifactRef {
        &self.validation.artifact
    }
    pub(crate) fn key(&self) -> anyhow::Result<String> {
        Ok(serde_json::to_string(&(
            &self.artifact().binding.task_id,
            self.artifact().binding.revision,
        ))?)
    }
}
pub fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
pub struct Store {
    pub(crate) connection: Connection,
}
pub(crate) fn ensure_version(version: &str) -> anyhow::Result<()> {
    anyhow::ensure!(version == VERSION, "unsupported integration version");
    Ok(())
}
pub(crate) fn room(tx: &Transaction<'_>, table: &str) -> anyhow::Result<()> {
    let sql = match table {
        "artifacts" => "SELECT count(*) FROM artifacts",
        "validations" => "SELECT count(*) FROM validations",
        "acceptances" => "SELECT count(*) FROM acceptances",
        "outbox" => "SELECT count(*) FROM outbox",
        _ => anyhow::bail!("unsupported bounded table"),
    };
    let count: u64 = tx.query_row(sql, [], |r| r.get(0))?;
    anyhow::ensure!(count < CAPACITY, "store capacity");
    Ok(())
}
// Known Core-authored schema layouts. Extra unrelated objects are left alone.
// SQLite drops IF NOT EXISTS from sqlite_schema. Runs of whitespace outside
// literals collapse to one separator, preserving token boundaries. Equivalent
// layouts with other punctuation spacing fail closed rather than being guessed.
// We do not repair missing tables or safety triggers.
pub(crate) type SchemaObject = (&'static str, &'static str, &'static str);
pub(crate) const ARTIFACT_SCHEMA: &[SchemaObject] = &[
    ("table", "artifacts", "CREATE TABLE IF NOT EXISTS artifacts(identity TEXT PRIMARY KEY,reference TEXT NOT NULL,bytes BLOB NOT NULL CHECK(length(bytes)<=1048576));"),
    ("table", "validations", "CREATE TABLE IF NOT EXISTS validations(identity TEXT PRIMARY KEY,record TEXT NOT NULL,artifact_identity TEXT NOT NULL REFERENCES artifacts(identity));"),
    ("table", "acceptances", "CREATE TABLE IF NOT EXISTS acceptances(identity TEXT PRIMARY KEY,record TEXT NOT NULL,artifact_identity TEXT NOT NULL REFERENCES artifacts(identity));"),
    ("trigger", "artifacts_immutable", "CREATE TRIGGER IF NOT EXISTS artifacts_immutable BEFORE UPDATE ON artifacts BEGIN SELECT RAISE(ABORT,'immutable artifact');END;"),
    ("trigger", "artifacts_retained", "CREATE TRIGGER IF NOT EXISTS artifacts_retained BEFORE DELETE ON artifacts BEGIN SELECT RAISE(ABORT,'retained artifact');END;"),
    ("trigger", "validations_immutable", "CREATE TRIGGER IF NOT EXISTS validations_immutable BEFORE UPDATE ON validations BEGIN SELECT RAISE(ABORT,'immutable validation');END;"),
    ("trigger", "validations_retained", "CREATE TRIGGER IF NOT EXISTS validations_retained BEFORE DELETE ON validations BEGIN SELECT RAISE(ABORT,'retained validation');END;"),
    ("trigger", "acceptances_immutable", "CREATE TRIGGER IF NOT EXISTS acceptances_immutable BEFORE UPDATE ON acceptances BEGIN SELECT RAISE(ABORT,'immutable acceptance');END;"),
    ("trigger", "acceptances_retained", "CREATE TRIGGER IF NOT EXISTS acceptances_retained BEFORE DELETE ON acceptances BEGIN SELECT RAISE(ABORT,'retained acceptance');END;"),
];
#[cfg(feature = "delivery-runtime")]
pub(crate) fn schema_object_exists(connection: &Connection, name: &str) -> anyhow::Result<bool> {
    Ok(connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name=?1)",
        [name],
        |row| row.get(0),
    )?)
}
fn normalized_schema(sql: &str) -> String {
    // Only remove the bootstrap clause at a known CREATE prefix, never inside
    // a quoted literal. SQLite omits this clause from its stored definition.
    let sql = if let Some(rest) = sql.strip_prefix("CREATE TABLE IF NOT EXISTS ") {
        format!("CREATE TABLE {rest}")
    } else if let Some(rest) = sql.strip_prefix("CREATE TRIGGER IF NOT EXISTS ") {
        format!("CREATE TRIGGER {rest}")
    } else {
        sql.to_owned()
    };
    let mut normalized = String::new();
    let mut quoted = false;
    let mut pending_space = false;
    for c in sql.chars() {
        if !quoted && c.is_ascii_whitespace() {
            pending_space = !normalized.is_empty();
            continue;
        }
        if pending_space {
            // Preserve a token separator: PRIMARYKEY is an SQLite type name,
            // not the PRIMARY KEY constraint. Never concatenate SQL tokens.
            normalized.push(' ');
            pending_space = false;
        }
        if c == '\'' {
            quoted = !quoted;
        }
        normalized.push(if quoted { c } else { c.to_ascii_lowercase() });
    }
    normalized.trim_end_matches(';').to_owned()
}
pub(crate) fn require_schema(
    connection: &Connection,
    objects: &[SchemaObject],
) -> anyhow::Result<()> {
    for (kind, name, sql) in objects {
        let mut statement =
            connection.prepare("SELECT type,sql FROM sqlite_master WHERE name=?1")?;
        let rows = statement
            .query_map([name], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        anyhow::ensure!(
            rows.len() == 1
                && rows[0].0 == *kind
                && normalized_schema(&rows[0].1) == normalized_schema(sql),
            "missing or incompatible core schema object: {name}"
        );
    }
    Ok(())
}
pub(crate) fn create_schema(
    connection: &Connection,
    objects: &[SchemaObject],
) -> anyhow::Result<()> {
    for (_, _, sql) in objects {
        connection.execute_batch(sql)?;
    }
    Ok(())
}

fn require_unambiguous_store_path(path: &Path) -> anyhow::Result<()> {
    match path.symlink_metadata() {
        Ok(metadata) if metadata.is_symlink() => {
            return require_unambiguous_store_path(&path.canonicalize()?);
        }
        Ok(metadata) if metadata.len() != 0 => return Ok(()),
        Ok(_) => {}
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }

    // SQLite can discard a surviving journal when the main file is absent
    // or empty. Check before it has a chance to open the path at all.
    for suffix in ["-wal", "-shm", "-journal"] {
        let mut sidecar = path.as_os_str().to_os_string();
        sidecar.push(suffix);
        match Path::new(&sidecar).symlink_metadata() {
            Ok(_) => {
                anyhow::bail!("core store has a surviving SQLite sidecar without its main file")
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

fn require_artifact_schema(connection: &Connection) -> anyhow::Result<()> {
    let version: u64 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    anyhow::ensure!(version == 1, "unsupported core store schema");
    require_schema(connection, ARTIFACT_SCHEMA)
}

impl Store {
    pub fn open(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let path = path.as_ref();
        let name = path.as_os_str().as_encoded_bytes();
        anyhow::ensure!(
            !name.is_empty() && name != b":memory:" && !name.starts_with(b"file:"),
            "core store requires an ordinary file path"
        );
        require_unambiguous_store_path(path)?;
        let mut connection = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        connection.busy_timeout(Duration::from_secs(5))?;
        let version: u64 = connection.pragma_query_value(None, "user_version", |r| r.get(0))?;
        anyhow::ensure!(
            version == 0 || version == 1,
            "unsupported core store schema"
        );
        let journal_mode: String =
            connection.query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))?;
        anyhow::ensure!(
            journal_mode == "wal",
            "core store requires WAL journal mode"
        );
        connection.execute_batch(
            "PRAGMA synchronous=FULL;PRAGMA foreign_keys=ON;PRAGMA max_page_count=524288;",
        )?;
        // Validate and initialize under one write lock. A version marker alone
        // must never turn an incomplete journal into a new empty store.
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current: u64 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
        anyhow::ensure!(
            current == 0 || current == 1,
            "unsupported concurrent core schema"
        );
        if current == 0 {
            let existing: u64 = tx.query_row(
                "SELECT count(*) FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'",
                [],
                |r| r.get(0),
            )?;
            anyhow::ensure!(
                existing == 0,
                "unversioned nonempty database is not a core store"
            );
            create_schema(&tx, ARTIFACT_SCHEMA)?;
            tx.pragma_update(None, "user_version", 1)?;
        }
        require_schema(&tx, ARTIFACT_SCHEMA)?;
        tx.commit()?;
        Ok(Self { connection })
    }
    pub fn put(
        &mut self,
        version: &str,
        binding: Binding,
        artifact_id: String,
        artifact_revision: u64,
        bytes: &[u8],
    ) -> anyhow::Result<ArtifactRef> {
        ensure_version(version)?;
        anyhow::ensure!(bytes.len() <= MAX_BYTES, "artifact byte capacity");
        let reference = ArtifactRef {
            binding,
            artifact_id,
            artifact_revision,
            sha256: digest(bytes),
        };
        anyhow::ensure!(reference.valid(), "invalid artifact identity");
        let key = reference.key()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_artifact_schema(&tx)?;
        let old: Option<(String, Vec<u8>)> = tx
            .query_row(
                "SELECT reference,bytes FROM artifacts WHERE identity=?1",
                [&key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((old, data)) = old {
            anyhow::ensure!(
                serde_json::from_str::<ArtifactRef>(&old)? == reference && data == bytes,
                "immutable artifact conflict"
            );
            return Ok(reference);
        }
        room(&tx, "artifacts")?;
        tx.execute(
            "INSERT INTO artifacts VALUES(?1,?2,?3)",
            params![key, serde_json::to_string(&reference)?, bytes],
        )?;
        tx.commit()?;
        Ok(reference)
    }
    pub fn bytes(&self, reference: &ArtifactRef) -> anyhow::Result<Vec<u8>> {
        let tx = self.connection.unchecked_transaction()?;
        Self::read_bytes(&tx, reference)
    }
    pub(crate) fn read_bytes(
        connection: &Connection,
        reference: &ArtifactRef,
    ) -> anyhow::Result<Vec<u8>> {
        anyhow::ensure!(reference.valid(), "invalid artifact reference");
        // Inspect schema and bytes in the same transaction, even on an
        // already-open handle. A correct BLOB alone cannot qualify the store.
        require_artifact_schema(connection)?;
        let (stored, bytes): (String, Vec<u8>) = connection.query_row(
            "SELECT reference,bytes FROM artifacts WHERE identity=?1",
            [reference.key()?],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        anyhow::ensure!(
            serde_json::from_str::<ArtifactRef>(&stored)? == *reference
                && bytes.len() <= MAX_BYTES
                && digest(&bytes) == reference.sha256,
            "artifact bytes/reference mismatch"
        );
        Ok(bytes)
    }
    pub fn validate<V: Validator>(
        &mut self,
        version: &str,
        artifact: &ArtifactRef,
        policy_revision: &str,
        validator: &V,
    ) -> anyhow::Result<Validation> {
        ensure_version(version)?;
        let validator_revision = validator.revision().to_owned();
        anyhow::ensure!(
            artifact.valid()
                && valid_id(&validator_revision)
                && policy_revision == artifact.binding.policy_revision,
            "invalid validation binding"
        );
        let bytes = self.bytes(artifact)?;
        let validation = Validation {
            artifact: artifact.clone(),
            validator_revision,
            policy_revision: policy_revision.into(),
            passed: validator.validate(artifact, &bytes, policy_revision),
        };
        anyhow::ensure!(validation.valid(), "invalid validation binding");
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::read_bytes(&tx, artifact)?;
        let old: Option<String> = tx
            .query_row(
                "SELECT record FROM validations WHERE identity=?1",
                [validation.key()?],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(old) = old {
            anyhow::ensure!(
                serde_json::from_str::<Validation>(&old)? == validation,
                "immutable validation conflict"
            );
            return Ok(validation);
        }
        room(&tx, "validations")?;
        tx.execute(
            "INSERT INTO validations VALUES(?1,?2,?3)",
            params![
                validation.key()?,
                serde_json::to_string(&validation)?,
                artifact.key()?
            ],
        )?;
        tx.commit()?;
        Ok(validation)
    }
    pub fn accept<A: AcceptanceAuthority>(
        &mut self,
        version: &str,
        validation: &Validation,
        authority: &A,
    ) -> anyhow::Result<Accepted> {
        ensure_version(version)?;
        anyhow::ensure!(
            validation.valid() && validation.passed,
            "validation must pass"
        );
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        Self::read_bytes(&tx, &validation.artifact)?;
        let stored: String = tx.query_row(
            "SELECT record FROM validations WHERE identity=?1",
            [validation.key()?],
            |r| r.get(0),
        )?;
        anyhow::ensure!(
            serde_json::from_str::<Validation>(&stored)? == *validation,
            "exact validation missing"
        );
        anyhow::ensure!(authority.verify(validation), "acceptance denied");
        let accepted = Accepted {
            validation: validation.clone(),
        };
        let key = accepted.key()?;
        let old: Option<String> = tx
            .query_row(
                "SELECT record FROM acceptances WHERE identity=?1",
                [&key],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(old) = old {
            anyhow::ensure!(
                serde_json::from_str::<Accepted>(&old)? == accepted,
                "accepted revision conflict"
            );
            return Ok(accepted);
        }
        room(&tx, "acceptances")?;
        tx.execute(
            "INSERT INTO acceptances VALUES(?1,?2,?3)",
            params![
                key,
                serde_json::to_string(&accepted)?,
                accepted.artifact().key()?
            ],
        )?;
        tx.commit()?;
        Ok(accepted)
    }
    pub fn accepted(&self, accepted: &Accepted) -> anyhow::Result<Vec<u8>> {
        // Keep acceptance, validation and bytes in one read snapshot. Outbox callers
        // already inside a transaction retain their existing snapshot.
        if self.connection.is_autocommit() {
            let tx = self.connection.unchecked_transaction()?;
            Self::read_accepted(&tx, accepted)
        } else {
            Self::read_accepted(&self.connection, accepted)
        }
    }
    /// Validate the retained row links and bytes in the caller's read snapshot.
    pub(crate) fn read_accepted(
        connection: &Connection,
        accepted: &Accepted,
    ) -> anyhow::Result<Vec<u8>> {
        anyhow::ensure!(
            accepted.validation.valid() && accepted.validation.passed,
            "invalid acceptance"
        );
        let artifact_key = accepted.artifact().key()?;
        let (stored, artifact_identity): (String, String) = connection.query_row(
            "SELECT record,artifact_identity FROM acceptances WHERE identity=?1",
            [accepted.key()?],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        anyhow::ensure!(
            serde_json::from_str::<Accepted>(&stored)? == *accepted
                && artifact_identity == artifact_key,
            "accepted reference conflict"
        );
        let (validation_record, validation_artifact): (String, String) = connection.query_row(
            "SELECT record,artifact_identity FROM validations WHERE identity=?1",
            [accepted.validation.key()?],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        anyhow::ensure!(
            serde_json::from_str::<Validation>(&validation_record)? == accepted.validation
                && validation_artifact == artifact_key,
            "retained validation conflict"
        );
        Self::read_bytes(connection, accepted.artifact())
    }
}
