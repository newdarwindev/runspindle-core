//! Opt-in, durable approval of exact evaluated candidate bytes.
//!
//! This records authorization only. It does not load a model, grant provider
//! access, or claim serving/output state. Trust is resolved afresh per request.
use crate::durable::{self, ArtifactRef, Store};
use ring::signature::{UnparsedPublicKey, ED25519};
use rusqlite::{
    params, Connection, OpenFlags, OptionalExtension, Transaction, TransactionBehavior,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    time::Duration,
};

pub const VERSION: &str = "runspindle.candidate-approval.v1";
pub const DOMAIN: &[u8] = b"runspindle.candidate-approval.v1\0ed25519\0";
pub const CAPACITY: u64 = 1024;
pub const MAX_REQUEST_BYTES: usize = 65_536;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct EvaluationReceipt {
    pub version: String,
    pub candidate_sha256: String,
    pub baseline_sha256: String,
    pub dataset_manifest_sha256: String,
    pub heldout_split_sha256: String,
    pub policy_revision: String,
    pub heldout_passed: bool,
    pub heldout_cases: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SafetyReceipt {
    pub version: String,
    pub evaluation_sha256: String,
    pub policy_revision: String,
    pub passed: bool,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CostReceipt {
    pub version: String,
    pub evaluation_sha256: String,
    pub spend_microusd: u64,
    pub provider_calls: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct BudgetReceipt {
    pub version: String,
    pub max_spend_microusd: u64,
    pub max_provider_calls: u64,
}

/// All references point to immutable Core artifact bytes and are covered by the
/// approver signature. `generation` is the expected current head generation.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ApprovalRequest {
    pub version: String,
    pub namespace: String,
    pub generation: u64,
    pub request_id: String,
    pub approver_issuer: String,
    pub approver_key_id: String,
    pub candidate: ArtifactRef,
    pub baseline: ArtifactRef,
    pub dataset_manifest: ArtifactRef,
    pub heldout_split: ArtifactRef,
    pub evaluation: ArtifactRef,
    pub safety: ArtifactRef,
    pub cost: ArtifactRef,
    pub budget: ArtifactRef,
    pub predecessor: Option<ArtifactRef>,
    pub policy_revision: String,
    pub not_before_ms: u64,
    pub expires_at_ms: u64,
}
impl ApprovalRequest {
    pub fn signing_bytes(&self) -> anyhow::Result<Vec<u8>> {
        anyhow::ensure!(self.valid(), "invalid candidate approval request");
        let mut bytes = DOMAIN.to_vec();
        bytes.extend(canonical(self)?);
        anyhow::ensure!(
            bytes.len() <= MAX_REQUEST_BYTES,
            "candidate approval capacity"
        );
        Ok(bytes)
    }
    fn valid(&self) -> bool {
        self.version == VERSION
            && self.generation < i64::MAX as u64
            && self.not_before_ms < self.expires_at_ms
            && valid_id(&self.namespace)
            && valid_id(&self.request_id)
            && valid_id(&self.approver_issuer)
            && valid_id(&self.approver_key_id)
            && valid_id(&self.policy_revision)
            && [
                &self.candidate,
                &self.baseline,
                &self.dataset_manifest,
                &self.heldout_split,
                &self.evaluation,
                &self.safety,
                &self.cost,
                &self.budget,
            ]
            .iter()
            .all(|r| r.valid())
            && [
                &self.candidate.binding,
                &self.baseline.binding,
                &self.dataset_manifest.binding,
                &self.heldout_split.binding,
                &self.evaluation.binding,
                &self.safety.binding,
                &self.cost.binding,
                &self.budget.binding,
            ]
            .windows(2)
            .all(|w| w[0] == w[1])
            && self
                .predecessor
                .as_ref()
                .is_none_or(|r| r.valid() && r.binding == self.candidate.binding)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Approver {
    pub issuer: String,
    pub key_id: String,
    pub namespace: String,
    pub candidate_sha256: String,
    pub policy_revision: String,
    pub generation: u64,
    pub max_spend_microusd: u64,
    pub max_provider_calls: u64,
    pub role: String,
    pub trust_epoch: u64,
    pub public_key: Vec<u8>,
    pub not_before_ms: u64,
    pub expires_at_ms: u64,
    pub revoked: bool,
}
pub trait TrustSource {
    /// Resolve current authoritative state; never accept roots from the request.
    fn resolve(
        &self,
        issuer: &str,
        key_id: &str,
        namespace: &str,
        candidate_sha256: &str,
        policy_revision: &str,
        generation: u64,
    ) -> anyhow::Result<Approver>;
}

const TRUST_SCHEMA: &[(&str, &str, &str)] = &[
    ("table", "approver_grants", "CREATE TABLE approver_grants(issuer TEXT NOT NULL,key_id TEXT NOT NULL,namespace TEXT NOT NULL,candidate_sha256 TEXT NOT NULL,policy_revision TEXT NOT NULL,generation INTEGER NOT NULL CHECK(generation>=0),trust_epoch INTEGER NOT NULL CHECK(trust_epoch>0),public_key BLOB NOT NULL CHECK(length(public_key)=32),not_before_ms INTEGER NOT NULL,expires_at_ms INTEGER NOT NULL CHECK(expires_at_ms>not_before_ms),max_spend_microusd INTEGER NOT NULL CHECK(max_spend_microusd>=0),max_provider_calls INTEGER NOT NULL CHECK(max_provider_calls>=0),PRIMARY KEY(issuer,key_id,namespace,candidate_sha256,policy_revision,generation,trust_epoch));"),
    ("table", "approver_revocations", "CREATE TABLE approver_revocations(issuer TEXT NOT NULL,key_id TEXT NOT NULL,namespace TEXT NOT NULL,candidate_sha256 TEXT NOT NULL,policy_revision TEXT NOT NULL,generation INTEGER NOT NULL,trust_epoch INTEGER NOT NULL,PRIMARY KEY(issuer,key_id,namespace,candidate_sha256,policy_revision,generation,trust_epoch));"),
    ("trigger", "approver_grants_immutable", "CREATE TRIGGER approver_grants_immutable BEFORE UPDATE ON approver_grants BEGIN SELECT RAISE(ABORT,'immutable approver grant');END;"),
    ("trigger", "approver_grants_retained", "CREATE TRIGGER approver_grants_retained BEFORE DELETE ON approver_grants BEGIN SELECT RAISE(ABORT,'retained approver grant');END;"),
    ("trigger", "approver_revocations_immutable", "CREATE TRIGGER approver_revocations_immutable BEFORE UPDATE ON approver_revocations BEGIN SELECT RAISE(ABORT,'immutable approver revocation');END;"),
    ("trigger", "approver_revocations_retained", "CREATE TRIGGER approver_revocations_retained BEFORE DELETE ON approver_revocations BEGIN SELECT RAISE(ABORT,'retained approver revocation');END;"),
];

/// Operator-managed trust root; protect its path and write access in deployment.
pub struct TrustStore {
    path: PathBuf,
    connection: Connection,
}

/// Reopens the protected trust database for every resolution to observe revocation.
pub struct SqliteTrustSource {
    path: PathBuf,
}

impl TrustStore {
    pub fn open(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let path = path.as_ref();
        anyhow::ensure!(
            !path.as_os_str().is_empty() && path.as_os_str() != ":memory:",
            "candidate trust store requires a file path"
        );
        let mut connection = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        connection.busy_timeout(Duration::from_secs(5))?;
        anyhow::ensure!(
            connection.query_row("PRAGMA journal_mode=WAL", [], |row| row.get::<_, String>(0))?
                == "wal",
            "candidate trust store requires WAL"
        );
        connection.execute_batch("PRAGMA synchronous=FULL;PRAGMA max_page_count=65536;")?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version: u64 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
        anyhow::ensure!(
            version == 0 || version == 1,
            "unsupported candidate trust schema"
        );
        if version == 0 {
            let objects: u64 = tx.query_row(
                "SELECT count(*) FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'",
                [],
                |row| row.get(0),
            )?;
            anyhow::ensure!(objects == 0, "unversioned nonempty candidate trust store");
            for (_, _, sql) in TRUST_SCHEMA {
                tx.execute_batch(sql)?;
            }
            tx.pragma_update(None, "user_version", 1)?;
        }
        trust_schema(&tx)?;
        tx.commit()?;
        Ok(Self {
            path: path.to_path_buf(),
            connection,
        })
    }

    pub fn source(&self) -> SqliteTrustSource {
        SqliteTrustSource {
            path: self.path.clone(),
        }
    }

    pub fn grant(&mut self, approver: &Approver) -> anyhow::Result<()> {
        validate_approver(approver)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        trust_schema(&tx)?;
        tx.execute(
            "INSERT INTO approver_grants VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
            params![
                approver.issuer,
                approver.key_id,
                approver.namespace,
                approver.candidate_sha256,
                approver.policy_revision,
                i64::try_from(approver.generation)?,
                i64::try_from(approver.trust_epoch)?,
                approver.public_key,
                i64::try_from(approver.not_before_ms)?,
                i64::try_from(approver.expires_at_ms)?,
                i64::try_from(approver.max_spend_microusd)?,
                i64::try_from(approver.max_provider_calls)?,
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn revoke(&mut self, approver: &Approver) -> anyhow::Result<()> {
        validate_approver(approver)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        trust_schema(&tx)?;
        let identity = params![
            approver.issuer,
            approver.key_id,
            approver.namespace,
            approver.candidate_sha256,
            approver.policy_revision,
            i64::try_from(approver.generation)?,
            i64::try_from(approver.trust_epoch)?,
        ];
        let exists: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM approver_grants WHERE issuer=?1 AND key_id=?2 AND namespace=?3 AND candidate_sha256=?4 AND policy_revision=?5 AND generation=?6 AND trust_epoch=?7)",
            identity,
            |row| row.get(0),
        )?;
        anyhow::ensure!(exists, "unknown candidate approver grant");
        tx.execute(
            "INSERT OR IGNORE INTO approver_revocations VALUES(?1,?2,?3,?4,?5,?6,?7)",
            identity,
        )?;
        tx.commit()?;
        Ok(())
    }
}

impl TrustSource for SqliteTrustSource {
    fn resolve(
        &self,
        issuer: &str,
        key_id: &str,
        namespace: &str,
        candidate_sha256: &str,
        policy_revision: &str,
        generation: u64,
    ) -> anyhow::Result<Approver> {
        let connection = Connection::open_with_flags(
            &self.path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        connection.busy_timeout(Duration::from_secs(5))?;
        connection.execute_batch("PRAGMA query_only=ON;")?;
        trust_schema(&connection)?;
        type GrantRow = (u64, Vec<u8>, u64, u64, u64, u64, bool);
        let grant: Option<GrantRow> = connection
            .query_row(
                "SELECT g.trust_epoch,g.public_key,g.not_before_ms,g.expires_at_ms,g.max_spend_microusd,g.max_provider_calls,EXISTS(SELECT 1 FROM approver_revocations r WHERE r.issuer=g.issuer AND r.key_id=g.key_id AND r.namespace=g.namespace AND r.candidate_sha256=g.candidate_sha256 AND r.policy_revision=g.policy_revision AND r.generation=g.generation AND r.trust_epoch=g.trust_epoch) FROM approver_grants g WHERE g.issuer=?1 AND g.key_id=?2 AND g.namespace=?3 AND g.candidate_sha256=?4 AND g.policy_revision=?5 AND g.generation=?6 ORDER BY g.trust_epoch DESC LIMIT 1",
                params![issuer,key_id,namespace,candidate_sha256,policy_revision,i64::try_from(generation)?],
                |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?,row.get(5)?,row.get(6)?)),
            )
            .optional()?;
        let (
            trust_epoch,
            public_key,
            not_before_ms,
            expires_at_ms,
            max_spend_microusd,
            max_provider_calls,
            revoked,
        ) = grant.ok_or_else(|| anyhow::anyhow!("candidate approver grant not found"))?;
        Ok(Approver {
            issuer: issuer.to_owned(),
            key_id: key_id.to_owned(),
            namespace: namespace.to_owned(),
            candidate_sha256: candidate_sha256.to_owned(),
            policy_revision: policy_revision.to_owned(),
            generation,
            max_spend_microusd,
            max_provider_calls,
            role: "candidate_approver".into(),
            trust_epoch,
            public_key,
            not_before_ms,
            expires_at_ms,
            revoked,
        })
    }
}

fn validate_approver(approver: &Approver) -> anyhow::Result<()> {
    anyhow::ensure!(
        approver.role == "candidate_approver"
            && valid_id(&approver.issuer)
            && valid_id(&approver.key_id)
            && valid_id(&approver.namespace)
            && lowercase_hex(&approver.candidate_sha256, 64)
            && valid_id(&approver.policy_revision)
            && approver.trust_epoch > 0
            && approver.public_key.len() == 32
            && approver.not_before_ms < approver.expires_at_ms
            && !approver.revoked,
        "invalid candidate approver grant"
    );
    for value in [
        approver.generation,
        approver.trust_epoch,
        approver.not_before_ms,
        approver.expires_at_ms,
        approver.max_spend_microusd,
        approver.max_provider_calls,
    ] {
        i64::try_from(value)?;
    }
    Ok(())
}

fn trust_schema(connection: &Connection) -> anyhow::Result<()> {
    let version: u64 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    anyhow::ensure!(version == 1, "unsupported candidate trust schema");
    for (kind, name, sql) in TRUST_SCHEMA {
        let (found_kind, found_sql): (String, String) = connection.query_row(
            "SELECT type,sql FROM sqlite_master WHERE name=?1",
            [name],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        anyhow::ensure!(
            found_kind == *kind && normalize_sql(&found_sql) == normalize_sql(sql),
            "incompatible candidate trust schema"
        );
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApprovalRecord {
    pub request: ApprovalRequest,
    pub signature_hex: String,
    pub issuer: String,
    pub key_id: String,
    pub trust_epoch: u64,
    pub receipt_sha256: String,
}

const SCHEMA: &[(&str, &str, &str)] = &[
    ("table", "approval_heads", "CREATE TABLE approval_heads(namespace TEXT PRIMARY KEY,next_generation INTEGER NOT NULL CHECK(next_generation>=0),candidate_reference TEXT);"),
    ("table", "candidate_approvals", "CREATE TABLE candidate_approvals(namespace TEXT NOT NULL,request_id TEXT NOT NULL,generation INTEGER NOT NULL,request BLOB NOT NULL,signature_hex TEXT NOT NULL,issuer TEXT NOT NULL,key_id TEXT NOT NULL,trust_epoch INTEGER NOT NULL,receipt_sha256 TEXT NOT NULL,PRIMARY KEY(namespace,request_id),UNIQUE(namespace,generation));"),
    ("trigger", "candidate_approvals_immutable", "CREATE TRIGGER candidate_approvals_immutable BEFORE UPDATE ON candidate_approvals BEGIN SELECT RAISE(ABORT,'immutable approval');END;"),
    ("trigger", "candidate_approvals_retained", "CREATE TRIGGER candidate_approvals_retained BEFORE DELETE ON candidate_approvals BEGIN SELECT RAISE(ABORT,'retained approval');END;"),
];
fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
}
fn lowercase_hex(value: &str, length: usize) -> bool {
    value.len() == length
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn canonical<T: Serialize>(value: &T) -> anyhow::Result<Vec<u8>> {
    let value = serde_json::to_value(value)?;
    let mut bytes = Vec::new();
    canonical_value(&value, &mut bytes)?;
    Ok(bytes)
}
fn canonical_value(value: &serde_json::Value, out: &mut Vec<u8>) -> anyhow::Result<()> {
    match value {
        serde_json::Value::Object(object) => {
            let mut entries = object.iter().collect::<Vec<_>>();
            entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
            out.push(b'{');
            for (index, (key, value)) in entries.into_iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                out.extend(serde_json::to_vec(key)?);
                out.push(b':');
                canonical_value(value, out)?;
            }
            out.push(b'}');
        }
        serde_json::Value::Array(values) => {
            out.push(b'[');
            for (index, value) in values.iter().enumerate() {
                if index > 0 {
                    out.push(b',');
                }
                canonical_value(value, out)?;
            }
            out.push(b']');
        }
        _ => out.extend(serde_json::to_vec(value)?),
    }
    Ok(())
}
fn schema(connection: &Connection) -> anyhow::Result<()> {
    let version: u64 = connection.pragma_query_value(None, "user_version", |r| r.get(0))?;
    anyhow::ensure!(version == 1, "unsupported candidate approval schema");
    for (kind, name, sql) in SCHEMA {
        let (found_kind, found_sql): (String, String) = connection.query_row(
            "SELECT type,sql FROM sqlite_master WHERE name=?1",
            [name],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        anyhow::ensure!(
            found_kind == *kind && normalize_sql(&found_sql) == normalize_sql(sql),
            "incompatible candidate approval schema"
        );
    }
    Ok(())
}
fn normalize_sql(sql: &str) -> String {
    sql.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .trim_end_matches(';')
        .to_ascii_lowercase()
}

pub struct ApprovalStore {
    connection: Connection,
}
impl ApprovalStore {
    pub fn open(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let path = path.as_ref();
        anyhow::ensure!(
            !path.as_os_str().is_empty() && path.as_os_str() != ":memory:",
            "approval store requires a file path"
        );
        let mut connection = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        connection.busy_timeout(Duration::from_secs(5))?;
        anyhow::ensure!(
            connection.query_row("PRAGMA journal_mode=WAL", [], |r| r.get::<_, String>(0))?
                == "wal",
            "approval store requires WAL"
        );
        connection.execute_batch("PRAGMA synchronous=FULL;PRAGMA max_page_count=65536;")?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let version: u64 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
        anyhow::ensure!(
            version == 0 || version == 1,
            "unsupported candidate approval schema"
        );
        if version == 0 {
            let objects: u64 = tx.query_row(
                "SELECT count(*) FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'",
                [],
                |r| r.get(0),
            )?;
            anyhow::ensure!(objects == 0, "unversioned nonempty approval store");
            for (_, _, sql) in SCHEMA {
                tx.execute_batch(sql)?;
            }
            tx.pragma_update(None, "user_version", 1)?;
        }
        schema(&tx)?;
        tx.commit()?;
        Ok(Self { connection })
    }

    pub fn approve<T: TrustSource>(
        &mut self,
        artifacts: &Store,
        request: &ApprovalRequest,
        signature_hex: &str,
        trust: &T,
        now_ms: u64,
    ) -> anyhow::Result<ApprovalRecord> {
        let signing = request.signing_bytes()?;
        anyhow::ensure!(
            lowercase_hex(signature_hex, 128),
            "invalid approval signature"
        );
        let signature = decode_hex(signature_hex)?;
        let approver = trust.resolve(
            &request.approver_issuer,
            &request.approver_key_id,
            &request.namespace,
            &request.candidate.sha256,
            &request.policy_revision,
            request.generation,
        )?;
        let request_budget: BudgetReceipt = typed(&artifacts.bytes(&request.budget)?)?;
        anyhow::ensure!(
            !approver.revoked
                && approver.role == "candidate_approver"
                && approver.issuer == request.approver_issuer
                && approver.key_id == request.approver_key_id
                && approver.namespace == request.namespace
                && approver.candidate_sha256 == request.candidate.sha256
                && approver.policy_revision == request.policy_revision
                && approver.generation == request.generation
                && request_budget.version == VERSION
                && request_budget.max_spend_microusd <= approver.max_spend_microusd
                && request_budget.max_provider_calls <= approver.max_provider_calls
                && valid_id(&approver.issuer)
                && valid_id(&approver.key_id)
                && approver.trust_epoch > 0
                && approver.public_key.len() == 32
                && approver.not_before_ms <= now_ms
                && now_ms < approver.expires_at_ms
                && request.not_before_ms <= now_ms
                && now_ms < request.expires_at_ms,
            "approval authority denied"
        );
        UnparsedPublicKey::new(&ED25519, &approver.public_key)
            .verify(&signing, &signature)
            .map_err(|_| anyhow::anyhow!("approval signature denied"))?;
        verify_evidence(artifacts, request)?;
        let receipt_material = canonical(&(
            request,
            signature_hex,
            &approver.issuer,
            &approver.key_id,
            approver.trust_epoch,
        ))?;
        let record = ApprovalRecord {
            request: request.clone(),
            signature_hex: signature_hex.to_owned(),
            issuer: approver.issuer,
            key_id: approver.key_id,
            trust_epoch: approver.trust_epoch,
            receipt_sha256: format!("{:x}", Sha256::digest(receipt_material)),
        };
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        schema(&tx)?;
        let old: Option<(Vec<u8>, String, String, String, u64, String)> = tx.query_row(
            "SELECT request,signature_hex,issuer,key_id,trust_epoch,receipt_sha256 FROM candidate_approvals WHERE namespace=?1 AND request_id=?2",
            params![request.namespace, request.request_id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))
        ).optional()?;
        if let Some((old_request, old_signature, issuer, key_id, epoch, receipt)) = old {
            anyhow::ensure!(
                old_request == canonical(request)?
                    && old_signature == signature_hex
                    && issuer == record.issuer
                    && key_id == record.key_id
                    && epoch == record.trust_epoch
                    && receipt == record.receipt_sha256,
                "approval request conflict"
            );
            return Ok(record);
        }
        let head: Option<(u64, Option<String>)> = tx
            .query_row(
                "SELECT next_generation,candidate_reference FROM approval_heads WHERE namespace=?1",
                [&request.namespace],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let (next, previous) = head.unwrap_or((0, None));
        let previous = previous
            .map(|value| serde_json::from_str::<ArtifactRef>(&value))
            .transpose()?;
        anyhow::ensure!(
            request.generation == next && request.predecessor == previous,
            "stale generation or predecessor"
        );
        if let Some(reference) = &request.predecessor {
            artifacts.bytes(reference)?;
        }
        verify_global_budget(&tx, artifacts, request)?;
        let count: u64 =
            tx.query_row("SELECT count(*) FROM candidate_approvals", [], |r| r.get(0))?;
        anyhow::ensure!(count < CAPACITY, "approval history capacity");
        tx.execute(
            "INSERT INTO candidate_approvals VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)",
            params![
                request.namespace,
                request.request_id,
                request.generation,
                canonical(request)?,
                signature_hex,
                record.issuer,
                record.key_id,
                record.trust_epoch,
                record.receipt_sha256
            ],
        )?;
        tx.execute("INSERT INTO approval_heads(namespace,next_generation,candidate_reference) VALUES(?1,?2,?3) ON CONFLICT(namespace) DO UPDATE SET next_generation=excluded.next_generation,candidate_reference=excluded.candidate_reference", params![request.namespace,request.generation+1,serde_json::to_string(&request.candidate)?])?;
        tx.commit()?;
        Ok(record)
    }
}

fn verify_global_budget(
    tx: &Transaction<'_>,
    store: &Store,
    request: &ApprovalRequest,
) -> anyhow::Result<()> {
    let mut statement = tx.prepare("SELECT request FROM candidate_approvals")?;
    let retained = statement
        .query_map([], |row| row.get::<_, Vec<u8>>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    drop(statement);

    let mut ceiling: Option<(u64, u64)> = None;
    let mut spend = 0_u64;
    let mut calls = 0_u64;
    let mut evaluations = HashMap::<String, CostReceipt>::new();
    for bytes in retained {
        let approved: ApprovalRequest = serde_json::from_slice(&bytes)?;
        let budget: BudgetReceipt = typed(&store.bytes(&approved.budget)?)?;
        let cost: CostReceipt = typed(&store.bytes(&approved.cost)?)?;
        anyhow::ensure!(
            budget.version == VERSION && cost.version == VERSION,
            "invalid retained budget evidence"
        );
        ceiling = Some(match ceiling {
            Some((max_spend, max_calls)) => (
                max_spend.min(budget.max_spend_microusd),
                max_calls.min(budget.max_provider_calls),
            ),
            None => (budget.max_spend_microusd, budget.max_provider_calls),
        });
        anyhow::ensure!(
            cost.evaluation_sha256 == approved.evaluation.sha256,
            "retained cost is not bound to its evaluation"
        );
        if let Some(previous) = evaluations.get(&approved.evaluation.sha256) {
            anyhow::ensure!(
                previous == &cost,
                "conflicting cost evidence for one evaluation"
            );
        } else {
            evaluations.insert(approved.evaluation.sha256.clone(), cost.clone());
            spend = spend
                .checked_add(cost.spend_microusd)
                .ok_or_else(|| anyhow::anyhow!("global spend overflow"))?;
            calls = calls
                .checked_add(cost.provider_calls)
                .ok_or_else(|| anyhow::anyhow!("global provider-call overflow"))?;
        }
    }

    let budget: BudgetReceipt = typed(&store.bytes(&request.budget)?)?;
    let cost: CostReceipt = typed(&store.bytes(&request.cost)?)?;
    anyhow::ensure!(
        budget.version == VERSION && cost.version == VERSION,
        "invalid global budget evidence"
    );
    if let Some((max_spend, max_calls)) = ceiling {
        anyhow::ensure!(
            budget.max_spend_microusd <= max_spend && budget.max_provider_calls <= max_calls,
            "global budget ceiling increased"
        );
    }
    anyhow::ensure!(
        cost.evaluation_sha256 == request.evaluation.sha256,
        "cost evidence is not bound to its evaluation"
    );
    if let Some(previous) = evaluations.get(&request.evaluation.sha256) {
        anyhow::ensure!(
            previous == &cost,
            "conflicting cost evidence for one evaluation"
        );
    } else {
        spend = spend
            .checked_add(cost.spend_microusd)
            .ok_or_else(|| anyhow::anyhow!("global spend overflow"))?;
        calls = calls
            .checked_add(cost.provider_calls)
            .ok_or_else(|| anyhow::anyhow!("global provider-call overflow"))?;
    }
    anyhow::ensure!(
        spend <= budget.max_spend_microusd && calls <= budget.max_provider_calls,
        "global candidate budget exceeded"
    );
    Ok(())
}

fn verify_evidence(store: &Store, request: &ApprovalRequest) -> anyhow::Result<()> {
    let candidate = store.bytes(&request.candidate)?;
    let baseline = store.bytes(&request.baseline)?;
    let dataset = store.bytes(&request.dataset_manifest)?;
    let split = store.bytes(&request.heldout_split)?;
    let evaluation_bytes = store.bytes(&request.evaluation)?;
    let safety_bytes = store.bytes(&request.safety)?;
    let cost_bytes = store.bytes(&request.cost)?;
    let budget_bytes = store.bytes(&request.budget)?;
    let evaluation: EvaluationReceipt = typed(&evaluation_bytes)?;
    let safety: SafetyReceipt = typed(&safety_bytes)?;
    let cost: CostReceipt = typed(&cost_bytes)?;
    let budget: BudgetReceipt = typed(&budget_bytes)?;
    anyhow::ensure!(
        evaluation.version == VERSION
            && evaluation.candidate_sha256 == durable::digest(&candidate)
            && evaluation.baseline_sha256 == durable::digest(&baseline)
            && evaluation.dataset_manifest_sha256 == durable::digest(&dataset)
            && evaluation.heldout_split_sha256 == durable::digest(&split)
            && evaluation.policy_revision == request.policy_revision
            && evaluation.heldout_passed
            && evaluation.heldout_cases > 0,
        "candidate evaluation evidence denied"
    );
    anyhow::ensure!(
        safety.version == VERSION
            && safety.evaluation_sha256 == request.evaluation.sha256
            && safety.policy_revision == request.policy_revision
            && safety.passed,
        "candidate safety evidence denied"
    );
    anyhow::ensure!(
        cost.version == VERSION
            && cost.evaluation_sha256 == request.evaluation.sha256
            && cost.provider_calls > 0,
        "candidate cost evidence denied"
    );
    anyhow::ensure!(
        budget.version == VERSION
            && cost.spend_microusd <= budget.max_spend_microusd
            && cost.provider_calls <= budget.max_provider_calls,
        "candidate budget evidence denied"
    );
    Ok(())
}
fn typed<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> anyhow::Result<T> {
    anyhow::ensure!(
        bytes.len() <= MAX_REQUEST_BYTES,
        "candidate evidence capacity"
    );
    serde_json::from_slice(bytes).map_err(|_| anyhow::anyhow!("invalid candidate evidence"))
}
fn decode_hex(value: &str) -> anyhow::Result<Vec<u8>> {
    anyhow::ensure!(lowercase_hex(value, 128), "invalid signature");
    Ok((0..128)
        .step_by(2)
        .map(|i| u8::from_str_radix(&value[i..i + 2], 16).expect("validated signature hex"))
        .collect())
}
