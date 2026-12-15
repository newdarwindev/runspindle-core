#![cfg(feature = "candidate-approval")]
use ring::signature::{Ed25519KeyPair, KeyPair};
use runspindle_core::{
    candidate_approval::{
        ApprovalRequest, ApprovalStore, Approver, BudgetReceipt, CostReceipt, EvaluationReceipt,
        SafetyReceipt, SqliteTrustSource, TrustSource, TrustStore, VERSION,
    },
    durable::{self, ArtifactRef, Store},
    runtime::Binding,
};
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Barrier,
    },
    thread,
};

static ID: AtomicU64 = AtomicU64::new(0);
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "core-candidate-{}-{}",
            std::process::id(),
            ID.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn file(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).unwrap();
    }
}
fn key() -> Ed25519KeyPair {
    Ed25519KeyPair::from_seed_unchecked(&[7; 32]).unwrap()
}
fn rotated_key() -> Ed25519KeyPair {
    Ed25519KeyPair::from_seed_unchecked(&[8; 32]).unwrap()
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn binding() -> Binding {
    Binding {
        task_id: "task".into(),
        revision: 1,
        operation_id: "op".into(),
        policy_revision: "policy".into(),
        host_id: "host".into(),
        workspace_id: "workspace".into(),
        lease_epoch: 1,
    }
}
#[derive(Clone)]
struct Trust {
    revoked: bool,
    role: String,
    epoch: u64,
    namespace: String,
    max_spend_microusd: u64,
    max_provider_calls: u64,
    candidate_sha256: String,
    policy_revision: String,
    generation: u64,
}
impl Trust {
    fn for_request(request: &ApprovalRequest) -> Self {
        Self {
            revoked: false,
            role: "candidate_approver".into(),
            epoch: 4,
            namespace: request.namespace.clone(),
            max_spend_microusd: 20,
            max_provider_calls: 100,
            candidate_sha256: request.candidate.sha256.clone(),
            policy_revision: request.policy_revision.clone(),
            generation: request.generation,
        }
    }
}
impl TrustSource for Trust {
    fn resolve(
        &self,
        issuer: &str,
        key_id: &str,
        namespace: &str,
        candidate_sha256: &str,
        policy_revision: &str,
        generation: u64,
    ) -> anyhow::Result<Approver> {
        anyhow::ensure!(
            issuer == "review-team" && key_id == "key-1" && namespace == self.namespace,
            "unknown approver"
        );
        anyhow::ensure!(
            candidate_sha256 == self.candidate_sha256
                && policy_revision == self.policy_revision
                && generation == self.generation,
            "approval scope denied"
        );
        Ok(Approver {
            issuer: issuer.into(),
            key_id: key_id.into(),
            namespace: namespace.into(),
            candidate_sha256: self.candidate_sha256.clone(),
            policy_revision: self.policy_revision.clone(),
            generation: self.generation,
            max_spend_microusd: self.max_spend_microusd,
            max_provider_calls: self.max_provider_calls,
            role: self.role.clone(),
            trust_epoch: self.epoch,
            public_key: key().public_key().as_ref().to_vec(),
            not_before_ms: 1,
            expires_at_ms: 20_000,
            revoked: self.revoked,
        })
    }
}
fn put(store: &mut Store, id: &str, bytes: &[u8]) -> ArtifactRef {
    store
        .put(durable::VERSION, binding(), id.into(), 1, bytes)
        .unwrap()
}
fn json<T: serde::Serialize>(v: &T) -> Vec<u8> {
    serde_json::to_vec(v).unwrap()
}
fn request(store: &mut Store) -> ApprovalRequest {
    let candidate = put(store, "candidate", b"candidate bytes");
    let baseline = put(store, "baseline", b"baseline bytes");
    let dataset_manifest = put(store, "dataset", b"locked dataset");
    let heldout_split = put(store, "split", b"locked heldout split");
    let evaluation = put(
        store,
        "evaluation",
        &json(&EvaluationReceipt {
            version: VERSION.into(),
            candidate_sha256: candidate.sha256.clone(),
            baseline_sha256: baseline.sha256.clone(),
            dataset_manifest_sha256: dataset_manifest.sha256.clone(),
            heldout_split_sha256: heldout_split.sha256.clone(),
            policy_revision: "policy".into(),
            heldout_passed: true,
            heldout_cases: 2,
        }),
    );
    let safety = put(
        store,
        "safety",
        &json(&SafetyReceipt {
            version: VERSION.into(),
            evaluation_sha256: evaluation.sha256.clone(),
            policy_revision: "policy".into(),
            passed: true,
        }),
    );
    let cost = put(
        store,
        "cost",
        &json(&CostReceipt {
            version: VERSION.into(),
            evaluation_sha256: evaluation.sha256.clone(),
            spend_microusd: 10,
            provider_calls: 2,
        }),
    );
    let budget = put(
        store,
        "budget",
        &json(&BudgetReceipt {
            version: VERSION.into(),
            max_spend_microusd: 20,
            max_provider_calls: 100,
        }),
    );
    ApprovalRequest {
        version: VERSION.into(),
        namespace: "local".into(),
        generation: 0,
        request_id: "approval-1".into(),
        approver_issuer: "review-team".into(),
        approver_key_id: "key-1".into(),
        candidate,
        baseline,
        dataset_manifest,
        heldout_split,
        evaluation,
        safety,
        cost,
        budget,
        predecessor: None,
        policy_revision: "policy".into(),
        not_before_ms: 100,
        expires_at_ms: 10_000,
    }
}
fn set_evaluation_cost(
    store: &mut Store,
    request: &mut ApprovalRequest,
    id: &str,
    heldout_cases: u64,
    spend_microusd: u64,
    provider_calls: u64,
) {
    request.evaluation = put(
        store,
        &format!("{id}-evaluation"),
        &json(&EvaluationReceipt {
            version: VERSION.into(),
            candidate_sha256: request.candidate.sha256.clone(),
            baseline_sha256: request.baseline.sha256.clone(),
            dataset_manifest_sha256: request.dataset_manifest.sha256.clone(),
            heldout_split_sha256: request.heldout_split.sha256.clone(),
            policy_revision: request.policy_revision.clone(),
            heldout_passed: true,
            heldout_cases,
        }),
    );
    request.safety = put(
        store,
        &format!("{id}-safety"),
        &json(&SafetyReceipt {
            version: VERSION.into(),
            evaluation_sha256: request.evaluation.sha256.clone(),
            policy_revision: request.policy_revision.clone(),
            passed: true,
        }),
    );
    request.cost = put(
        store,
        &format!("{id}-cost"),
        &json(&CostReceipt {
            version: VERSION.into(),
            evaluation_sha256: request.evaluation.sha256.clone(),
            spend_microusd,
            provider_calls,
        }),
    );
}
fn signed(req: &ApprovalRequest) -> String {
    hex(key().sign(&req.signing_bytes().unwrap()).as_ref())
}

#[test]
fn signing_bytes_check_generation_and_predecessor_bounds() {
    let temp = Temp::new();
    let mut artifacts = Store::open(temp.file("artifacts.sqlite")).unwrap();
    let mut req = request(&mut artifacts);
    assert!(req.signing_bytes().is_ok());

    // The next generation must still fit in a signed SQLite integer.
    req.generation = i64::MAX as u64 - 1;
    req.predecessor = Some(req.baseline.clone());
    assert!(req.signing_bytes().is_ok());
    for generation in [i64::MAX as u64, u64::MAX] {
        req.generation = generation;
        assert!(req.signing_bytes().is_err());
    }

    req.generation = 1;
    let mut predecessor = req.baseline.clone();
    predecessor.binding.lease_epoch += 1;
    assert!(predecessor.valid());
    req.predecessor = Some(predecessor);
    assert!(req.signing_bytes().is_err());

    let mut predecessor = req.baseline.clone();
    predecessor.artifact_revision = 0;
    req.predecessor = Some(predecessor);
    assert!(req.signing_bytes().is_err());
}

#[test]
fn exact_approval_is_durable_idempotent_and_generation_bound() {
    let temp = Temp::new();
    let mut artifacts = Store::open(temp.file("artifacts.sqlite")).unwrap();
    let req = request(&mut artifacts);
    let signature = signed(&req);
    let trust = Trust::for_request(&req);
    let mut approvals = ApprovalStore::open(temp.file("approvals.sqlite")).unwrap();
    let first = approvals
        .approve(&artifacts, &req, &signature, &trust, 1000)
        .unwrap();
    assert_eq!(
        approvals
            .approve(&artifacts, &req, &signature, &trust, 1000)
            .unwrap(),
        first
    );
    drop(approvals);
    let mut approvals = ApprovalStore::open(temp.file("approvals.sqlite")).unwrap();
    assert_eq!(
        approvals
            .approve(&artifacts, &req, &signature, &trust, 1000)
            .unwrap(),
        first
    );
    let mut other_namespace = req.clone();
    other_namespace.namespace = "other-serving-namespace".into();
    other_namespace.request_id = "approval-other-namespace".into();
    other_namespace.budget = put(
        &mut artifacts,
        "other-namespace-budget",
        &json(&BudgetReceipt {
            version: VERSION.into(),
            max_spend_microusd: 21,
            max_provider_calls: 100,
        }),
    );
    assert!(approvals
        .approve(
            &artifacts,
            &other_namespace,
            &signed(&other_namespace),
            &Trust::for_request(&other_namespace),
            1000,
        )
        .is_err());
    let mut repeated_evaluation = req.clone();
    repeated_evaluation.namespace = "other-serving-namespace".into();
    repeated_evaluation.request_id = "approval-reused-evaluation".into();
    approvals
        .approve(
            &artifacts,
            &repeated_evaluation,
            &signed(&repeated_evaluation),
            &Trust::for_request(&repeated_evaluation),
            1000,
        )
        .unwrap();
    let mut next = request(&mut artifacts);
    next.generation = 1;
    next.request_id = "approval-2".into();
    next.predecessor = Some(req.candidate.clone());
    set_evaluation_cost(&mut artifacts, &mut next, "evaluation-1", 3, 10, 3);
    let mut wrong_predecessor = next.clone();
    wrong_predecessor.request_id = "approval-wrong-predecessor".into();
    wrong_predecessor.predecessor = Some(req.baseline.clone());
    assert!(approvals
        .approve(
            &artifacts,
            &wrong_predecessor,
            &signed(&wrong_predecessor),
            &Trust::for_request(&wrong_predecessor),
            1000,
        )
        .is_err());
    let next_sig = signed(&next);
    let mut raised_budget = next.clone();
    raised_budget.request_id = "approval-raised-budget".into();
    raised_budget.budget = put(
        &mut artifacts,
        "raised-budget",
        &json(&BudgetReceipt {
            version: VERSION.into(),
            max_spend_microusd: 21,
            max_provider_calls: 100,
        }),
    );
    assert!(approvals
        .approve(
            &artifacts,
            &raised_budget,
            &signed(&raised_budget),
            &Trust::for_request(&raised_budget),
            1000,
        )
        .is_err());
    let second = approvals
        .approve(
            &artifacts,
            &next,
            &next_sig,
            &Trust::for_request(&next),
            1000,
        )
        .unwrap();
    approvals
        .approve(
            &artifacts,
            &next,
            &next_sig,
            &Trust::for_request(&next),
            1000,
        )
        .unwrap();
    let mut over_calls = next.clone();
    over_calls.generation = 2;
    over_calls.request_id = "approval-over-global-calls".into();
    over_calls.predecessor = Some(next.candidate.clone());
    over_calls.budget = put(
        &mut artifacts,
        "lower-global-call-budget",
        &json(&BudgetReceipt {
            version: VERSION.into(),
            max_spend_microusd: 20,
            max_provider_calls: 5,
        }),
    );
    set_evaluation_cost(&mut artifacts, &mut over_calls, "evaluation-calls", 4, 0, 1);
    assert!(approvals
        .approve(
            &artifacts,
            &over_calls,
            &signed(&over_calls),
            &Trust::for_request(&over_calls),
            1000,
        )
        .unwrap_err()
        .to_string()
        .contains("global candidate budget exceeded"));
    let mut over_budget = next.clone();
    over_budget.generation = 2;
    over_budget.request_id = "approval-over-global-budget".into();
    over_budget.predecessor = Some(next.candidate.clone());
    set_evaluation_cost(&mut artifacts, &mut over_budget, "evaluation-2", 4, 11, 1);
    let over_budget_signature = signed(&over_budget);
    assert!(approvals
        .approve(
            &artifacts,
            &over_budget,
            &over_budget_signature,
            &Trust::for_request(&over_budget),
            1000,
        )
        .unwrap_err()
        .to_string()
        .contains("global candidate budget exceeded"));
    assert_eq!(
        approvals
            .approve(&artifacts, &req, &signature, &trust, 1000)
            .unwrap(),
        first
    );
    let mut stale = req.clone();
    stale.request_id = "approval-stale".into();
    let err = approvals
        .approve(&artifacts, &stale, &signed(&stale), &trust, 1000)
        .unwrap_err();
    assert_eq!(err.to_string(), "stale generation or predecessor");
    drop(approvals);

    let db = rusqlite::Connection::open_with_flags(
        temp.file("approvals.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let mut history = db
        .prepare(
            "SELECT generation, request_id, receipt_sha256 FROM candidate_approvals
             WHERE namespace = ?1 ORDER BY generation",
        )
        .unwrap();
    let rows: Vec<(u64, String, String)> = history
        .query_map([&req.namespace], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(
        rows,
        [
            (0, req.request_id, first.receipt_sha256),
            (1, next.request_id, second.receipt_sha256),
        ]
    );
    let (generation, candidate): (u64, String) = db
        .query_row(
            "SELECT next_generation, candidate_reference FROM approval_heads WHERE namespace = ?1",
            [&req.namespace],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(generation, 2);
    assert_eq!(
        serde_json::from_str::<ArtifactRef>(&candidate).unwrap(),
        next.candidate
    );
}

#[test]
fn concurrent_approvals_for_one_generation_commit_exactly_one_head() {
    const CONTENDERS: usize = 8;
    let temp = Temp::new();
    let artifact_path = temp.file("artifacts.sqlite");
    let approvals_path = temp.file("approvals.sqlite");
    let mut artifacts = Store::open(&artifact_path).unwrap();
    let base_request = request(&mut artifacts);
    drop(artifacts);

    let barrier = Arc::new(Barrier::new(CONTENDERS));
    let workers: Vec<_> = (0..CONTENDERS)
        .map(|index| {
            let mut request = base_request.clone();
            request.request_id = format!("concurrent-approval-{index}");
            let signature = signed(&request);
            let trust = Trust::for_request(&request);
            let artifact_path = artifact_path.clone();
            let approvals_path = approvals_path.clone();
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                let artifacts = Store::open(artifact_path).unwrap();
                let mut approvals = ApprovalStore::open(approvals_path).unwrap();
                barrier.wait();
                let accepted = approvals
                    .approve(&artifacts, &request, &signature, &trust, 1000)
                    .is_ok();
                (request, signature, trust, accepted)
            })
        })
        .collect();
    let results: Vec<_> = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect();
    let accepted: Vec<_> = results
        .iter()
        .filter(|(_, _, _, accepted)| *accepted)
        .collect();
    assert_eq!(
        accepted.len(),
        1,
        "one generation may accept only one request"
    );

    let artifacts = Store::open(&artifact_path).unwrap();
    let mut approvals = ApprovalStore::open(&approvals_path).unwrap();
    for (request, signature, trust, was_accepted) in results {
        let replay = approvals.approve(&artifacts, &request, &signature, &trust, 1000);
        assert_eq!(
            replay.is_ok(),
            was_accepted,
            "unexpected result for {}",
            request.request_id
        );
    }
}

#[test]
fn concurrent_namespaces_cannot_exceed_the_global_budget() {
    const CONTENDERS: usize = 8;
    let temp = Temp::new();
    let artifact_path = temp.file("artifacts.sqlite");
    let approvals_path = temp.file("approvals.sqlite");
    let mut artifacts = Store::open(&artifact_path).unwrap();
    let base_request = request(&mut artifacts);
    let requests: Vec<_> = (0..CONTENDERS)
        .map(|index| {
            let mut request = base_request.clone();
            request.namespace = format!("serving-{index}");
            request.request_id = format!("global-budget-{index}");
            set_evaluation_cost(
                &mut artifacts,
                &mut request,
                &format!("concurrent-{index}"),
                index as u64 + 1,
                10,
                index as u64 + 2,
            );
            request
        })
        .collect();
    drop(artifacts);

    let barrier = Arc::new(Barrier::new(CONTENDERS));
    let workers: Vec<_> = requests
        .into_iter()
        .map(|request| {
            let signature = signed(&request);
            let trust = Trust::for_request(&request);
            let artifact_path = artifact_path.clone();
            let approvals_path = approvals_path.clone();
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                let artifacts = Store::open(artifact_path).unwrap();
                let mut approvals = ApprovalStore::open(approvals_path).unwrap();
                barrier.wait();
                let accepted = approvals
                    .approve(&artifacts, &request, &signature, &trust, 1000)
                    .is_ok();
                (request, signature, trust, accepted)
            })
        })
        .collect();
    let results: Vec<_> = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect();
    let accepted: Vec<_> = results
        .iter()
        .filter(|(_, _, _, accepted)| *accepted)
        .collect();
    assert_eq!(accepted.len(), 2, "global spend must stop at its ceiling");

    let artifacts = Store::open(&artifact_path).unwrap();
    let mut approvals = ApprovalStore::open(&approvals_path).unwrap();
    for (request, signature, trust, was_accepted) in results {
        let replay = approvals.approve(&artifacts, &request, &signature, &trust, 1000);
        assert_eq!(
            replay.is_ok(),
            was_accepted,
            "unexpected result for {}",
            request.namespace
        );
    }
}

#[test]
fn sqlite_trust_source_reloads_grants_and_revocations() {
    let temp = Temp::new();
    let mut artifacts = Store::open(temp.file("artifacts.sqlite")).unwrap();
    let req = request(&mut artifacts);
    let grant = Trust::for_request(&req)
        .resolve(
            &req.approver_issuer,
            &req.approver_key_id,
            &req.namespace,
            &req.candidate.sha256,
            &req.policy_revision,
            req.generation,
        )
        .unwrap();
    let mut trust_store = TrustStore::open(temp.file("trust.sqlite")).unwrap();
    trust_store.grant(&grant).unwrap();
    let source: SqliteTrustSource = trust_store.source();
    assert_eq!(
        source
            .resolve(
                &req.approver_issuer,
                &req.approver_key_id,
                &req.namespace,
                &req.candidate.sha256,
                &req.policy_revision,
                req.generation,
            )
            .unwrap(),
        grant
    );
    assert!(source
        .resolve(
            &req.approver_issuer,
            &req.approver_key_id,
            "wrong-namespace",
            &req.candidate.sha256,
            &req.policy_revision,
            req.generation,
        )
        .is_err());

    let signature = signed(&req);
    let mut approvals = ApprovalStore::open(temp.file("approvals.sqlite")).unwrap();
    approvals
        .approve(&artifacts, &req, &signature, &source, 1000)
        .unwrap();
    trust_store.revoke(&grant).unwrap();
    trust_store.revoke(&grant).unwrap();
    assert!(
        source
            .resolve(
                &req.approver_issuer,
                &req.approver_key_id,
                &req.namespace,
                &req.candidate.sha256,
                &req.policy_revision,
                req.generation,
            )
            .unwrap()
            .revoked
    );
    assert!(approvals
        .approve(&artifacts, &req, &signature, &source, 1000)
        .is_err());
    let mut next = req.clone();
    next.generation = 1;
    next.request_id = "approval-after-key-rotation".into();
    next.approver_key_id = "key-2".into();
    next.predecessor = Some(req.candidate.clone());
    let mut rotated_grant = grant;
    rotated_grant.key_id = next.approver_key_id.clone();
    rotated_grant.generation = next.generation;
    rotated_grant.trust_epoch = 5;
    rotated_grant.public_key = rotated_key().public_key().as_ref().to_vec();
    trust_store.grant(&rotated_grant).unwrap();
    assert_eq!(
        source
            .resolve(
                &next.approver_issuer,
                &next.approver_key_id,
                &next.namespace,
                &next.candidate.sha256,
                &next.policy_revision,
                next.generation,
            )
            .unwrap(),
        rotated_grant
    );
    let next_signature = hex(rotated_key().sign(&next.signing_bytes().unwrap()).as_ref());
    approvals
        .approve(&artifacts, &next, &next_signature, &source, 1000)
        .unwrap();
}

#[test]
fn forged_revoked_wrong_role_expired_and_changed_requests_fail() {
    let temp = Temp::new();
    let mut artifacts = Store::open(temp.file("artifacts.sqlite")).unwrap();
    let req = request(&mut artifacts);
    let signature = signed(&req);
    let mut approvals = ApprovalStore::open(temp.file("approvals.sqlite")).unwrap();
    let good = Trust::for_request(&req);
    assert!(approvals
        .approve(&artifacts, &req, &"0".repeat(128), &good, 1000)
        .is_err());
    assert!(approvals
        .approve(
            &artifacts,
            &req,
            &signature,
            &Trust {
                role: "viewer".into(),
                ..good.clone()
            },
            1000
        )
        .is_err());
    assert!(approvals
        .approve(
            &artifacts,
            &req,
            &signature,
            &Trust {
                revoked: true,
                role: "candidate_approver".into(),
                epoch: 4,
                ..good.clone()
            },
            1000
        )
        .is_err());
    assert!(approvals
        .approve(&artifacts, &req, &signature, &good, 10_000)
        .is_err());
    assert!(approvals
        .approve(
            &artifacts,
            &req,
            &signature,
            &Trust {
                max_spend_microusd: 9,
                ..good.clone()
            },
            1000,
        )
        .is_err());
    let mut changed = req.clone();
    changed.policy_revision = "other".into();
    let changed_signature = signed(&changed);
    assert!(approvals
        .approve(&artifacts, &changed, &changed_signature, &good, 1000)
        .is_err());
    assert!(approvals
        .approve(&artifacts, &req, &signature, &good, 1000)
        .is_ok());
}

#[test]
fn failed_safety_over_budget_and_changed_evaluation_do_not_retain_approval() {
    for failure in ["safety", "budget", "evaluation"] {
        let temp = Temp::new();
        let mut artifacts = Store::open(temp.file("artifacts.sqlite")).unwrap();
        let mut req = request(&mut artifacts);
        let bytes = match failure {
            "safety" => json(&SafetyReceipt {
                version: VERSION.into(),
                evaluation_sha256: req.evaluation.sha256.clone(),
                policy_revision: "policy".into(),
                passed: false,
            }),
            "budget" => json(&BudgetReceipt {
                version: VERSION.into(),
                max_spend_microusd: 1,
                max_provider_calls: 1,
            }),
            _ => json(&EvaluationReceipt {
                version: VERSION.into(),
                candidate_sha256: req.candidate.sha256.clone(),
                baseline_sha256: req.baseline.sha256.clone(),
                dataset_manifest_sha256: req.dataset_manifest.sha256.clone(),
                heldout_split_sha256: req.heldout_split.sha256.clone(),
                policy_revision: "policy".into(),
                heldout_passed: false,
                heldout_cases: 2,
            }),
        };
        let ref_ = put(&mut artifacts, &format!("bad-{failure}"), &bytes);
        match failure {
            "safety" => req.safety = ref_,
            "budget" => req.budget = ref_,
            _ => req.evaluation = ref_,
        }
        // Rebuild dependent receipts when the evaluation reference changes so
        // this case specifically reaches the held-out negative check.
        if failure == "evaluation" {
            req.safety = put(
                &mut artifacts,
                "bad-evaluation-safety",
                &json(&SafetyReceipt {
                    version: VERSION.into(),
                    evaluation_sha256: req.evaluation.sha256.clone(),
                    policy_revision: "policy".into(),
                    passed: true,
                }),
            );
            req.cost = put(
                &mut artifacts,
                "bad-evaluation-cost",
                &json(&CostReceipt {
                    version: VERSION.into(),
                    evaluation_sha256: req.evaluation.sha256.clone(),
                    spend_microusd: 10,
                    provider_calls: 2,
                }),
            );
        }
        let signature = signed(&req);
        let trust = Trust::for_request(&req);
        let mut approvals = ApprovalStore::open(temp.file("approvals.sqlite")).unwrap();
        assert!(
            approvals
                .approve(&artifacts, &req, &signature, &trust, 1000)
                .is_err(),
            "{failure}"
        );
    }
}
