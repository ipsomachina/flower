//! Pure decisions shared by the browser host and native clients. The host
//! supplies history identity comparisons, validated replies and retry counts.
//! Neither decision needs the application's data or any access to storage.

/// Relationship of an incoming view to the current view.
pub enum History {
    /// First identified result for an empty view.
    First,
    /// Missing history or revision metadata prevents a comparison.
    Unknown,
    Changed,
    Same {
        previous: u64,
        incoming: u64,
    },
}

/// Cache reads use only Refresh, live streams reject only Stale.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Order {
    Keep = 0,
    Refresh = 1,
    Stale = 2,
}

/// Only a live reset can switch histories. At the same revision a peer can
/// restore an evicted payload or offer a larger part of a paged result.
pub fn view_order(history: History, reset: bool, missing: bool, wider: bool) -> Order {
    match history {
        History::First => Order::Refresh,
        History::Changed if !reset => Order::Stale,
        History::Same { previous, incoming } if incoming < previous => Order::Stale,
        History::Same { previous, incoming } if incoming > previous || missing || wider => {
            Order::Refresh
        }
        _ => Order::Keep,
    }
}

/// Classification after checking the transport response and receipt.
pub enum Reply {
    Receipt,
    Retry,
    Authorization,
    Verify,
    Blocked,
}

/// How to settle the current claim. Only a receipt can decide the outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u32)]
pub enum Settlement {
    Decide = 1,
    Wait = 2,
    Stop = 3,
    Exhausted = 4,
    Renewed = 5,
}

/// Credential renewal supersedes an old denial, including one for an
/// uncertain action. It cannot change a receipt or remove a server deadline.
pub fn settle(reply: Reply, attempts: u32, budget: u32, renewed: bool) -> Settlement {
    match reply {
        Reply::Receipt => Settlement::Decide,
        Reply::Authorization | Reply::Verify if renewed => Settlement::Renewed,
        Reply::Retry if attempts >= budget => Settlement::Exhausted,
        Reply::Retry | Reply::Authorization => Settlement::Wait,
        Reply::Verify | Reply::Blocked => Settlement::Stop,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_reset_can_change_histories() {
        assert_eq!(
            view_order(History::First, false, false, false),
            Order::Refresh
        );
        assert_eq!(view_order(History::Unknown, false, true, true), Order::Keep);
        assert_eq!(
            view_order(History::Changed, false, true, true),
            Order::Stale
        );
        assert_eq!(
            view_order(History::Changed, true, false, false),
            Order::Keep
        );
    }

    #[test]
    fn revisions_keep_full_precision_across_resets_and_eviction() {
        let revision = u64::MAX - 1;
        let incoming = |incoming| History::Same {
            previous: revision,
            incoming,
        };
        assert_eq!(
            view_order(incoming(u64::MAX), false, false, false),
            Order::Refresh
        );
        assert_eq!(
            view_order(incoming(revision - 1), true, true, true),
            Order::Stale
        );
        assert_eq!(
            view_order(incoming(revision), false, false, false),
            Order::Keep
        );
        assert_eq!(
            view_order(incoming(revision), false, true, false),
            Order::Refresh
        );
        assert_eq!(
            view_order(incoming(revision), false, false, true),
            Order::Refresh
        );
    }

    #[test]
    fn final_attempt_settles_receipts_and_preserves_uncertainty() {
        assert_eq!(settle(Reply::Receipt, 5, 5, true), Settlement::Decide);
        assert_eq!(settle(Reply::Retry, 4, 5, false), Settlement::Wait);
        assert_eq!(settle(Reply::Retry, 5, 5, false), Settlement::Exhausted);
        assert_eq!(settle(Reply::Verify, 5, 5, false), Settlement::Stop);
        assert_eq!(settle(Reply::Blocked, 5, 5, true), Settlement::Stop);
        assert_eq!(settle(Reply::Authorization, 5, 5, false), Settlement::Wait);
        assert_eq!(
            settle(Reply::Authorization, 5, 5, true),
            Settlement::Renewed
        );
        assert_eq!(settle(Reply::Verify, 5, 5, true), Settlement::Renewed);
    }
}
