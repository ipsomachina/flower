//! Match the complete logical order to an opt-in physical index.
use super::{
    Plan, access,
    parse::{Expr, Part, Predicate},
};
use alloc::string::String;
use alloc::vec::Vec;
use flower_sdk::Value;

pub struct PageOrder<'a> {
    pub partition: Vec<&'a Value>,
    pub exact: bool,
    pub descending: bool,
    pub key_descending: bool,
}

fn name(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Path(parts) => match parts.as_slice() {
            [Part::Field(field)] => Some(field),
            _ => None,
        },
        _ => None,
    }
}
fn conjuncts(pred: &Predicate) -> usize {
    match pred {
        Predicate::And(a, b) => conjuncts(a) + conjuncts(b),
        _ => 1,
    }
}
impl Plan {
    /// Match the exact prefix and the full physical order including the tie-break.
    /// Only String equality is used for partition lookup. Extra predicates may
    /// be applied on a bounded sequential walk, but invalidate physical ranks.
    pub fn page_order<'a>(&'a self, fields: &[String], params: &'a Value) -> Option<PageOrder<'a>> {
        let (sort, prefix) = fields.split_last()?;
        if self.join().is_some() {
            return None;
        }
        let (descending, key_descending) = match self.ast.order.as_slice() {
            [(s, d)] if name(s) == Some(sort) => (*d, false),
            [(s, d), (k, e)] if name(s) == Some(sort) && name(k) == Some("_key") => (*d, *e),
            _ => return None,
        };
        let mut partition = Vec::new();
        for field in prefix {
            let pred = self.ast.predicate.as_ref()?;
            let selector = access::equality(
                self,
                pred,
                field,
                flower_sdk::schema::Schema::String {
                    min_length: None,
                    max_length: None,
                    pattern: None,
                },
                &|_| true,
            )?;
            partition.push(access::value(selector, params).ok()?);
        }
        let exact = self.ast.predicate.as_ref().map_or(0, conjuncts) == prefix.len();
        Some(PageOrder {
            partition,
            exact,
            descending,
            key_descending,
        })
    }
    /// Whether a statement requests a traversal without a global output cap.
    pub fn requires_pagination(&self) -> bool {
        self.ast.limit_all
    }

    /// The total traversal cap, independent of the requested page size.
    pub fn page_limit(&self, params: &Value) -> flower_sdk::Result<Option<u64>> {
        Ok(if self.ast.limit_all {
            None
        } else {
            Some(self.limit(params)? as u64)
        })
    }
}
