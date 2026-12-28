//! An independent state machine for editable rows and retained command decisions.
//! Generations are model integers. Tests learn only their opaque spellings from
//! versioned reads; the model never consults Flower's revision, patch or MAC.
extern crate alloc;

use std::collections::{BTreeMap, HashMap};

use flower_engine::{
    GroupStore,
    engine::{CallOptions, Engine, MutationOptions, PrepareOutcome, RetryIdentity},
    retention::request_fingerprint_with_entity,
    retry::ScopedIdentity,
    runtime::NativeRuntime,
};
use flower_sdk::{EntityVersion, Value, Versioned, prelude::*};

#[collection(name = "parcels", key = u32, value = u32)]
pub struct Parcels;
#[collection(name = "charges", key = u32, value = u32)]
pub struct Charges;

#[query]
pub fn read(ctx: &mut QueryCtx<'_, '_>, key: u32) -> Result<Option<Versioned<u32>>> {
    Parcels::get_versioned(ctx, &key)
}
#[query]
pub fn balance(ctx: &mut QueryCtx<'_, '_>, key: u32) -> Result<u32> {
    Ok(Charges::get(ctx, &key)?.unwrap_or(0))
}

#[mutation]
pub fn ordinary(ctx: &mut MutationCtx<'_, '_>, key: u32, value: Option<u32>) -> Result<()> {
    match value {
        Some(number) => Parcels::set(ctx, &key, &number),
        None => Parcels::delete(ctx, &key),
    }
}
#[mutation]
pub fn pay(ctx: &mut MutationCtx<'_, '_>, key: u32, value: u32, decline: bool) -> Result<u32> {
    Parcels::require_version(ctx, &key)?;
    let total = Charges::get(ctx, &key)?.unwrap_or(0) + 1;
    Charges::set(ctx, &key, &total)?;
    Parcels::set(ctx, &key, &value)?;
    if decline {
        return Err(fail("payment_declined", "Payment declined"));
    }
    Ok(total)
}
static APP: App = App::new(&[&Parcels, &Charges, &READ, &BALANCE, &ORDINARY, &PAY]);

#[derive(Clone, Debug, PartialEq, Eq)]
struct Command {
    id: u64,
    key: u32,
    token: EntityVersion,
    value: u32,
    decline: bool,
}

type Decision = std::result::Result<u32, String>;
#[derive(Default)]
struct Model {
    // Includes no tombstones. Only the test oracle keeps the mapping of issued
    // validators, so it can also recognize an illegal reuse after deletion.
    rows: BTreeMap<u32, (u32, usize)>,
    issued: HashMap<String, (u32, usize)>,
    current: HashMap<(u32, usize), EntityVersion>,
    decisions: BTreeMap<u64, (Command, Decision)>,
    charges: [u32; 4],
    serial: usize,
}

impl Model {
    fn put(&mut self, key: u32, value: Option<u32>) {
        self.serial += 1;
        if let Some(value) = value {
            self.rows.insert(key, (value, self.serial));
        } else {
            self.rows.remove(&key);
        }
    }
    fn decide(&mut self, command: &Command) -> Decision {
        if let Some((saved, decision)) = self.decisions.get(&command.id) {
            return if saved == command {
                decision.clone()
            } else {
                Err("identity_conflict".into())
            };
        }
        let current = self
            .rows
            .get(&command.key)
            .map(|(_, generation)| (command.key, *generation));
        let result = if command.decline {
            Err("payment_declined".into())
        } else if current.is_none() || self.issued.get(&command.token.0).copied() != current {
            Err("stale_entity".into())
        } else {
            self.put(command.key, Some(command.value));
            self.charges[command.key as usize] += 1;
            Ok(self.charges[command.key as usize])
        };
        self.decisions
            .insert(command.id, (command.clone(), result.clone()));
        result
    }
    fn verify(&mut self, engine: &Engine) {
        for key in 0..4 {
            let args = ReadArgs { key }.encode().unwrap();
            let query = |name| {
                engine
                    .invoke_query(b"db", "edit", name, &args, &CallOptions::default())
                    .unwrap()
            };
            assert_eq!(
                u32::decode(query("balance")).unwrap(),
                self.charges[key as usize]
            );
            let read = Option::<Versioned<u32>>::decode(query("read")).unwrap();
            assert_eq!(
                read.as_ref().map(|r| r.value),
                self.rows.get(&key).map(|(value, _)| *value)
            );
            if let Some(row) = read {
                let (_, generation) = self.rows[&key];
                let key_state = (key, generation);
                assert_eq!(
                    *self
                        .issued
                        .entry(row.version.0.clone())
                        .or_insert(key_state),
                    key_state
                );
                assert_eq!(
                    self.current
                        .entry(key_state)
                        .or_insert_with(|| row.version.clone()),
                    &row.version
                );
            }
        }
    }
    fn draft(&self, id: u64, key: u32, value: u32, decline: bool) -> Command {
        let (_, generation) = self.rows[&key];
        Command {
            id,
            key,
            token: self.current[&(key, generation)].clone(),
            value,
            decline,
        }
    }
}

struct Harness {
    engine: Engine,
    position: u64,
}
impl Harness {
    fn new() -> Self {
        let db = redb::Database::builder()
            .create_with_backend(redb::backends::InMemoryBackend::new())
            .unwrap();
        let mut engine = Engine::new(GroupStore::from_database(db, None).unwrap());
        let guest = NativeRuntime::new(&APP);
        engine
            .deploy(
                b"db",
                "edit",
                [4; 32],
                b"",
                &guest.manifest().unwrap(),
                Box::new(guest),
            )
            .unwrap();
        Self {
            engine,
            position: 0,
        }
    }
    fn submit(&mut self, prepared: Result<PrepareOutcome>) -> Result<Value> {
        match prepared? {
            PrepareOutcome::Done(result) | PrepareOutcome::Replayed(result, _) => result,
            PrepareOutcome::Patch(patch) => {
                self.position += 1;
                self.engine.apply_patch(&patch.patch, self.position)?.result
            }
        }
    }
    fn ordinary(&mut self, model: &mut Model, key: u32, value: Option<u32>) {
        let args = OrdinaryArgs { key, value }.encode().unwrap();
        let prepared = self.engine.prepare_mutation(
            b"db",
            "edit",
            "ordinary",
            &args,
            &MutationOptions::default(),
        );
        self.submit(prepared).unwrap();
        model.put(key, value);
        model.verify(&self.engine);
    }
    fn prepare(&mut self, command: &Command) -> Result<PrepareOutcome> {
        let args = PayArgs {
            key: command.key,
            value: command.value,
            decline: command.decline,
        }
        .encode()
        .unwrap();
        let mut intent = vec![0; 32];
        intent[..8].copy_from_slice(&command.id.to_be_bytes());
        let opts = MutationOptions {
            expected_entity_version: Some(command.token.clone()),
            retry: Some(RetryIdentity {
                identity: ScopedIdentity {
                    incarnation: 0,
                    epoch: 0,
                    intent,
                },
                fingerprint: request_fingerprint_with_entity(
                    "edit",
                    "pay",
                    &args,
                    None,
                    Some(&command.token),
                )
                .unwrap(),
            }),
            ..Default::default()
        };
        self.engine
            .prepare_mutation(b"db", "edit", "pay", &args, &opts)
    }
    fn check(&mut self, model: &mut Model, command: &Command, prepared: Result<PrepareOutcome>) {
        let expected = model.decide(command);
        let got = self
            .submit(prepared)
            .and_then(u32::decode)
            .map_err(|e| e.code);
        assert_eq!(got, expected, "command {command:?}");
        model.verify(&self.engine);
    }
}

#[test]
fn generated_edits_match_model_of_rows_generations_and_scoped_decisions() {
    // Explicit wrapping makes all generators portable, including debug test builds.
    for seed in [107_u64, 421, 1201] {
        let mut rng = seed;
        let mut next = || {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1);
            (rng >> 32) as u32
        };
        let (mut harness, mut model) = (Harness::new(), Model::default());
        for key in 0..4 {
            harness.ordinary(&mut model, key, Some(0));
        }
        let mut commands = Vec::<Command>::new();
        for index in 0..96 {
            let key = next() % 4;
            let value = next() % 3;
            let id = index * 2 + 1;
            let command = model.draft(id, key, value, false);
            let mut first = command.clone();
            match next() % 8 {
                0 => {
                    // Both overlay executions see the same old row before either applies.
                    let second = model.draft(id + 1, key, (value + 1) % 3, false);
                    let a = harness.prepare(&first);
                    let b = harness.prepare(&second);
                    harness.check(&mut model, &first, a);
                    harness.check(&mut model, &second, b);
                    commands.push(second);
                }
                1 => {
                    let prepared = harness.prepare(&first);
                    let old = model.rows[&key].0;
                    harness.ordinary(&mut model, key, None);
                    harness.ordinary(&mut model, key, Some(old));
                    harness.check(&mut model, &first, prepared);
                }
                2 => {
                    let prepared = harness.prepare(&first);
                    harness.ordinary(&mut model, (key + 1) % 4, Some(value));
                    harness.check(&mut model, &first, prepared);
                }
                action => {
                    if action == 3 {
                        first.decline = true;
                    }
                    if matches!(action, 4 | 5) && !commands.is_empty() {
                        first = commands[(next() as usize) % commands.len()].clone();
                        if action == 5 {
                            first.key = (first.key + 1) % 4;
                        }
                    }
                    if action == 6 {
                        let initial = model.rows[&key].0;
                        harness.ordinary(&mut model, key, Some(initial));
                    }
                    let prepared = harness.prepare(&first);
                    harness.check(&mut model, &first, prepared);
                }
            }
            commands.push(first);
        }

        // Even a well-formed but unissued validator cannot match an absent target.
        let mut unknown = model.draft(1_000, 0, 0, false);
        let last = unknown.token.0.pop().unwrap();
        unknown.token.0.push(if last == 'a' { 'b' } else { 'a' });
        assert!(!model.issued.contains_key(&unknown.token.0));
        harness.ordinary(&mut model, 0, None);
        let prepared = harness.prepare(&unknown);
        harness.check(&mut model, &unknown, prepared);
        harness.ordinary(&mut model, 0, Some(0));
        let replay = harness.prepare(&unknown);
        harness.check(&mut model, &unknown, replay);
    }
}
