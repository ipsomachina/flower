//! Route rules shared by the authoritative guest and its browser preview.
//! Only the guest reads the authenticated principal and current assignments.

#[cfg(feature = "server")]
extern crate alloc;

use std::collections::{BTreeMap, BTreeSet};

#[cfg_attr(feature = "server", derive(flower_sdk::FlowerType))]
#[cfg_attr(
    any(feature = "browser", test),
    derive(serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct Snapshot {
    pub driver: String,
    pub parcels: Vec<String>,
    pub complete: bool,
}

#[cfg_attr(
    any(feature = "browser", test),
    derive(serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct Action {
    pub parcel: String,
    pub intent: String,
    /// Driver named by the route at the time of the gesture.
    pub driver: String,
}

#[cfg_attr(feature = "server", derive(flower_sdk::FlowerType))]
pub struct Delivery {
    pub parcel: String,
    pub intent: String,
    pub driver: String,
}

#[cfg_attr(feature = "server", derive(flower_sdk::FlowerType))]
#[cfg_attr(any(feature = "browser", test), derive(serde::Serialize))]
pub struct View {
    pub remaining: Vec<String>,
    pub pending: Vec<String>,
    pub complete: bool,
}

pub fn valid_id(id: &str) -> bool {
    !id.is_empty()
}

#[derive(Debug)]
pub enum DeliveryError {
    Invalid,
    DriverChanged,
    Reassigned,
}

/// The same transition creates a preview or a proof. Its caller supplies
/// the assignment from the snapshot or the transaction's current row.
pub fn deliver(
    driver: &str,
    assigned: Option<&str>,
    action: &Action,
) -> Result<Delivery, DeliveryError> {
    if !valid_id(driver)
        || !valid_id(&action.driver)
        || !valid_id(&action.parcel)
        || !valid_id(&action.intent)
    {
        return Err(DeliveryError::Invalid);
    }
    if action.driver != driver {
        return Err(DeliveryError::DriverChanged);
    }
    if assigned != Some(driver) {
        return Err(DeliveryError::Reassigned);
    }
    Ok(Delivery {
        driver: driver.to_owned(),
        parcel: action.parcel.clone(),
        intent: action.intent.clone(),
    })
}

/// Keep host order for remaining stops and submission order for previews.
/// A page cannot prove anything about parcels outside it.
pub fn search(snapshot: &Snapshot, actions: &[Action], prefix: &str) -> Option<View> {
    if !valid_id(&snapshot.driver) {
        return None;
    }
    let mut assigned = BTreeSet::new();
    for parcel in &snapshot.parcels {
        if !valid_id(parcel) || !assigned.insert(parcel.as_str()) {
            return None;
        }
    }

    let mut seen = BTreeMap::new();
    let mut pending = Vec::new();
    for action in actions {
        if let Some(first) = seen.insert(&action.intent, &action.parcel)
            && first != &action.parcel
        {
            return None;
        }
        let current = assigned
            .contains(action.parcel.as_str())
            .then_some(snapshot.driver.as_str());
        let delivery = match deliver(&snapshot.driver, current, action) {
            Ok(delivery) => delivery,
            Err(DeliveryError::DriverChanged | DeliveryError::Reassigned) => continue,
            Err(DeliveryError::Invalid) => return None,
        };
        assigned.remove(delivery.parcel.as_str());
        if delivery.parcel.starts_with(prefix) {
            pending.push(delivery.parcel);
        }
    }
    let remaining = snapshot
        .parcels
        .iter()
        .filter(|id| id.starts_with(prefix) && assigned.contains(id.as_str()))
        .cloned()
        .collect();
    Some(View {
        remaining,
        pending,
        complete: snapshot.complete,
    })
}

#[cfg(any(feature = "browser", test))]
mod browser {
    use super::*;
    use flower_offline::Object;

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct Input {
        snapshot: Object<Snapshot>,
        actions: Vec<Object<Action>>,
        query: Object<Query>,
    }

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Query {
        prefix: String,
        journal: Option<Object<Journal>>,
    }

    /// The caller checks account and history before supplying journal rows.
    /// Revisions cross the JS boundary as decimal strings, including above 2^53.
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Journal {
        revision: String,
        receipts: Vec<Object<Receipt>>,
        heads: Vec<Object<Head>>,
    }

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Head {
        status: String,
        gesture: Object<Action>,
    }

    #[derive(serde::Deserialize, serde::Serialize)]
    #[serde(deny_unknown_fields)]
    struct Receipt {
        parcel: String,
        at: String,
        /// Only a matching proof query can show a subsequent reassignment.
        #[serde(skip_serializing_if = "Option::is_none")]
        assigned_here: Option<bool>,
    }

    #[derive(serde::Serialize)]
    pub(super) struct Projection {
        #[serde(flatten)]
        view: View,
        /// Retain the winning receipts if another tab forgets them while
        /// this route lags. A fresh route makes older evidence redundant.
        #[serde(skip_serializing_if = "Option::is_none")]
        receipts: Option<Vec<Receipt>>,
    }

    fn project(mut snapshot: Snapshot, journal: Journal, prefix: &str) -> Option<Projection> {
        let revision = journal.revision.parse::<u64>().ok()?;
        let mut latest = BTreeMap::<String, (u64, Receipt)>::new();
        for Object(receipt) in journal.receipts {
            let at = receipt.at.parse::<u64>().ok()?;
            if !valid_id(&receipt.parcel) {
                return None;
            }
            if at > revision && latest.get(&receipt.parcel).is_none_or(|(old, _)| at > *old) {
                latest.insert(receipt.parcel.clone(), (at, receipt));
            }
        }
        snapshot.parcels.retain(|parcel| {
            latest
                .get(parcel)
                .is_none_or(|(_, receipt)| receipt.assigned_here == Some(true))
        });
        // A blocked gesture or one under review still holds its place,
        // but cannot be previewed as another delivery.
        let actions: Vec<_> = journal
            .heads
            .into_iter()
            .filter(|Object(head)| {
                matches!(
                    head.status.as_str(),
                    "queued" | "sending" | "auth" | "retry"
                )
            })
            .map(|Object(head)| head.gesture.0)
            .collect();
        Some(Projection {
            view: search(&snapshot, &actions, prefix)?,
            receipts: Some(latest.into_values().map(|(_, receipt)| receipt).collect()),
        })
    }

    pub(super) fn evaluate(Object(input): Object<Input>) -> Option<Projection> {
        let query = input.query.0;
        if let Some(Object(journal)) = query.journal {
            // Journal heads and plain search gestures are two different
            // sources of ordering. Never silently combine them.
            if !input.actions.is_empty() {
                return None;
            }
            return project(input.snapshot.0, journal, &query.prefix);
        }
        let actions: Vec<_> = input.actions.into_iter().map(|a| a.0).collect();
        Some(Projection {
            view: search(&input.snapshot.0, &actions, &query.prefix)?,
            receipts: None,
        })
    }

    #[cfg(feature = "browser")]
    flower_offline::export!(evaluate);
}

#[cfg(test)]
mod tests {
    use super::*;
    use flower_offline::Buffers;

    fn stop(parcel: &str, intent: &str) -> Action {
        Action {
            parcel: parcel.into(),
            intent: intent.into(),
            driver: "Miles".into(),
        }
    }

    fn snapshot() -> Snapshot {
        Snapshot {
            driver: "Miles".into(),
            parcels: ["P2", "A1", "P1", "P3"].map(String::from).into(),
            complete: true,
        }
    }

    #[test]
    fn current_assignment_controls_the_delivery() {
        let action = stop("P2", "receipt");
        for owner in [None, Some("Ivy")] {
            assert!(matches!(
                deliver("Miles", owner, &action),
                Err(DeliveryError::Reassigned)
            ));
        }
        assert!(matches!(
            deliver("Miles", Some("Miles"), &stop("P2", "")),
            Err(DeliveryError::Invalid)
        ));
        let proof = deliver("Miles", Some("Miles"), &action).unwrap();
        assert!(matches!(
            deliver("Ivy", Some("Ivy"), &action),
            Err(DeliveryError::DriverChanged)
        ));
        assert_eq!(proof.driver, "Miles");
        assert_eq!(proof.parcel, action.parcel);
        assert_eq!(proof.intent, action.intent);
    }

    #[test]
    fn projects_only_visible_deliveries_once_and_preserves_partial_coverage() {
        let mut page = snapshot();
        let confirmed = search(&page, &[], "P").unwrap();
        assert_eq!(confirmed.remaining, ["P2", "P1", "P3"]);
        assert!(confirmed.pending.is_empty());
        assert!(confirmed.complete);
        page.complete = false;
        let actions = [
            stop("P3", "one"),
            stop("P3", "one"),
            stop("P3", "two"),
            stop("P0", "outside"),
            stop("A1", "filtered"),
            stop("P2", "three"),
        ];
        let view = search(&page, &actions, "P").unwrap();
        assert_eq!(view.remaining, ["P1"]);
        assert_eq!(view.pending, ["P3", "P2"]);
        assert!(!view.complete);
        assert_eq!(search(&page, &[], "").unwrap().remaining, page.parcels);
    }

    #[test]
    fn refuses_ambiguous_or_empty_ids() {
        let mut page = snapshot();
        assert!(search(&page, &[stop("P2", "a"), stop("P1", "a")], "").is_none());
        assert!(search(&page, &[stop("P2", "")], "").is_none());
        page.parcels.push("P3".into());
        assert!(search(&page, &[], "").is_none());
        page.parcels = vec![String::new()];
        assert!(search(&page, &[], "").is_none());
    }

    #[test]
    fn projects_large_routes_and_backlogs_without_truncating_ids() {
        let prefix = "é".repeat(513);
        let mut route = snapshot();
        route.parcels = (0..1_200).map(|i| format!("P{i}")).collect();
        route.parcels.push(format!("{prefix}1"));
        let actions: Vec<_> = route.parcels[..1_100]
            .iter()
            .map(|id| stop(id, &format!("delivery-{id}")))
            .collect();
        let view = search(&route, &actions, "").unwrap();
        assert_eq!(view.pending, route.parcels[..1_100]);
        assert_eq!(view.remaining, route.parcels[1_100..]);
        assert!(view.complete);
        let tail = search(&route, &actions, &prefix).unwrap();
        assert_eq!(tail.remaining, [format!("{prefix}1")]);
        assert!(tail.pending.is_empty());
    }

    #[test]
    fn receipt_and_proof_order_survive_journal_replay_across_the_full_u64_range() {
        let input = include_str!("../tests/journal.json");
        let output = project(input);
        assert_eq!(
            output,
            concat!(
                r#"{"remaining":["back","blocked","review","fresh"],"pending":["retry","queued"],"#,
                r#""complete":false,"receipts":[{"parcel":"back","at":"18446744073709551615","assigned_here":true},"#,
                r#"{"parcel":"delivered","at":"18446744073709551614"}]}"#
            )
        );
        let fresh = input.replace("18446744073709551613", "18446744073709551615");
        assert!(project(&fresh).ends_with(r#""receipts":[]}"#));
        assert_eq!(
            project(&input.replace("18446744073709551614", "18446744073709551616")),
            ""
        );
    }

    fn project(input: &str) -> String {
        let mut buffers = Buffers::default();
        buffers
            .input(input.len())
            .unwrap()
            .copy_from_slice(input.as_bytes());
        buffers.evaluate(browser::evaluate);
        String::from_utf8(buffers.output().to_vec()).unwrap()
    }

    #[test]
    fn wire_contract_rejects_positional_missing_duplicate_and_forged_fields() {
        let request = r#"{"snapshot":{"driver":"d","parcels":["a"],"complete":false},"actions":[{"parcel":"a","intent":"i","driver":"d"}],"query":{"prefix":""}}"#;
        assert_eq!(
            project(request),
            r#"{"remaining":[],"pending":["a"],"complete":false}"#
        );
        for bad in [
            request.replace(r#"{"prefix":""}"#, r#"[""]"#),
            request.replace(
                r#"{"parcel":"a","intent":"i","driver":"d"}"#,
                r#"["a","i","d"]"#,
            ),
            request.replace(r#","driver":"d""#, ""),
            request.replace(
                r#"{"driver":"d","parcels":["a"],"complete":false}"#,
                r#"["d",["a"],false]"#,
            ),
            request.replace(r#","complete":false"#, ""),
            request.replace(r#""driver":"d""#, r#""driver":"a","driver":"b""#),
            request.replace(r#""intent":"i""#, r#""intent":"i","driver":"d""#),
            request.replace("false", "0"),
        ] {
            assert_eq!(project(&bad), "");
        }
    }
}
