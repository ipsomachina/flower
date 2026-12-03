//! Equality access paths whose coverage follows from required conjuncts.
//! Legacy indexes omit missing/null fields, so every component must have an
//! equality constraint. Decimal equality can match several spellings ("07"
//! and "7"), so it cannot prove an exact physical key or index lookup.

use alloc::{collections::BTreeMap, string::String, vec::Vec};
use flower_sdk::{Result, Value, schema::Schema};

use crate::{
    Plan, invalid,
    parse::{Compare, Expr, Part, Predicate},
};

/// A local index from the deployed collection catalog.
#[derive(Clone, Debug)]
pub struct Index {
    /// Index name, resolved by the host within the source collection.
    pub name: String,
    /// Every indexed wire field, in stored component order.
    pub fields: Vec<String>,
}

/// A plan's parameter-bound read request. SQL still applies the entire
/// predicate after policy filtering, followed by logical sorting and LIMIT.
#[derive(Clone, Debug, PartialEq)]
pub enum Access<'a> {
    /// Explicitly permitted bounded full collection scan.
    CollectionScan,
    /// A logical primary key. Numeric zero has two physical spellings, including inside tuples.
    PrimaryKey(&'a Value),
    /// All physical buckets for one logical equality on every indexed field.
    IndexEquality {
        index: &'a str,
        components: Vec<&'a Value>,
    },
    /// A required equality compares with NULL and cannot be TRUE.
    Empty,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Path {
    Scan,
    Key(Expr),
    Index {
        name: String,
        fields: Vec<String>,
        values: Vec<Expr>,
    },
}

pub(super) fn equality<'a>(
    plan: &Plan,
    predicate: &'a Predicate,
    field: &str,
    schema: Schema,
    exact: &impl Fn(&Expr) -> bool,
) -> Option<&'a Expr> {
    fn side<'a>(left: &Expr, right: &'a Expr, field: &str) -> Option<&'a Expr> {
        if matches!(left, Expr::Path(parts) if matches!(parts.as_slice(), [Part::Field(name)] if name == field))
            && matches!(right, Expr::Param(_) | Expr::Literal { .. })
        {
            Some(right)
        } else {
            None
        }
    }
    match predicate {
        Predicate::And(a, b) => equality(plan, a, field, schema, exact)
            .or_else(|| equality(plan, b, field, schema, exact)),
        Predicate::Compare(a, Compare::Eq, b) => {
            let selector = side(a, b, field).or_else(|| side(b, a, field))?;
            if crate::inner(schema) == Schema::Null {
                // Older rows can contain non-NULL values after redeployment.
                // A decimal comparator can match several physical spellings.
                let comparison = plan.comparison_schema(a, b).ok()?;
                if crate::ordered(comparison) && !indexed_equality(comparison, true) {
                    return None;
                }
            }
            exact(selector).then_some(selector)
        }
        _ => None, // Equalities inside OR/NOT are not required conjuncts.
    }
}

// These schemas use structural Value equality (including the two equal
// numeric zeros), so the host can enumerate every matching physical key.
// Decimal comparisons intentionally have their own logical equality.
pub(super) fn indexed_equality(schema: Schema, tuple_key: bool) -> bool {
    match schema {
        Schema::Nullable { inner } => indexed_equality(*inner, tuple_key),
        Schema::String { .. }
        | Schema::Enum { .. }
        | Schema::Boolean
        | Schema::Int { .. }
        | Schema::Number { .. }
        | Schema::Null => true,
        Schema::Tuple { elements } if tuple_key => {
            elements.iter().all(|s| indexed_equality(*s, true))
        }
        _ => false,
    }
}

// Each numeric zero in a selector can independently take either sign in storage.
fn schema_encodings(schema: Schema) -> u32 {
    match schema {
        Schema::Nullable { inner } => schema_encodings(*inner),
        Schema::Number { min, max } | Schema::Int { min, max }
            if min.is_none_or(|n| n <= 0.0) && max.is_none_or(|n| n >= 0.0) =>
        {
            2
        }
        // A JSON selector can carry any number of nested zeros. An array
        // has no length bound, but needs only one encoding if none of its
        // elements can contain a signed zero.
        Schema::Json => u32::MAX,
        Schema::Array { element } if schema_encodings(*element) > 1 => u32::MAX,
        Schema::Object { fields } => fields.iter().fold(1_u32, |n, field| {
            n.saturating_mul(schema_encodings(field.schema))
        }),
        Schema::Tuple { elements } => elements.iter().fold(1_u32, |n, &element| {
            n.saturating_mul(schema_encodings(element))
        }),
        _ => 1,
    }
}

pub(super) fn value<'a>(expr: &'a Expr, params: &'a Value) -> Result<&'a Value> {
    match expr {
        Expr::Literal { value, .. } => Ok(value),
        Expr::Param(name) => params
            .as_object()
            .and_then(|p| p.get(name))
            .ok_or_else(|| invalid("missing bound access parameter")),
        _ => Err(invalid("access selector must be a literal or parameter")),
    }
}

impl Plan {
    pub(crate) fn max_selector_probes(&self, selectors: &[Expr]) -> u32 {
        let cap = self.budget.work.min(self.budget.bytes);
        selectors.iter().fold(1_u32, |n, expr| {
            let count = match expr {
                Expr::Literal {
                    value: Value::Number(v),
                    ..
                } if *v == 0.0 => 2,
                Expr::Literal { .. } => 1,
                _ => self
                    .expr_schema(expr)
                    .map_or(cap, |(s, _, _)| schema_encodings(s)),
            };
            n.saturating_mul(count).min(cap)
        })
    }

    /// Choose a policy-equivalent access path from the deployed catalog.
    /// `allow_scan = false` rejects deployment when no safe path exists.
    /// Choosing indexes by name makes the result independent of catalog order.
    pub fn with_indexes(self, indexes: &[Index], allow_scan: bool) -> Result<Self> {
        self.choose_indexes::<false>(indexes, allow_scan)
    }

    pub(super) fn with_write_indexes(self, indexes: &[Index]) -> Result<Self> {
        // An index name identifies a single physical keyspace. Conflicting
        // declarations would mix different equality buckets during writes.
        let mut definitions = BTreeMap::new();
        for index in indexes {
            if let Some(fields) = definitions.insert(&index.name, &index.fields)
                && fields != &index.fields
            {
                return Err(invalid("SQL writes require unambiguous index definitions"));
            }
        }
        self.choose_indexes::<true>(indexes, false)
    }

    fn choose_indexes<const WRITE: bool>(
        mut self,
        indexes: &[Index],
        allow_scan: bool,
    ) -> Result<Self> {
        self.access = Path::Scan;
        if let Some(predicate) = &self.ast.predicate {
            let canonical_key = indexed_equality(self.key, true);
            if (canonical_key || WRITE)
                && let Some(expr) = equality(&self, predicate, "_key", self.key, &|rhs| {
                    !WRITE || self.exact_write_selector(rhs, true, canonical_key)
                })
            {
                self.access = Path::Key(expr.clone());
            } else if let Some(fields) = crate::source_fields(self.value, self.join().is_some()) {
                let mut selected: Option<(&Index, Vec<Expr>)> = None;
                for index in indexes {
                    if index.fields.is_empty() || index.fields.len() > 64 {
                        continue;
                    }
                    let mut values = Vec::new();
                    for name in &index.fields {
                        let Some(field) = fields.iter().find(|f| f.name == name) else {
                            break;
                        };
                        let canonical = indexed_equality(field.schema, false);
                        if !canonical && !WRITE {
                            break;
                        }
                        let Some(expr) = equality(&self, predicate, name, field.schema, &|rhs| {
                            !WRITE || self.exact_write_selector(rhs, false, canonical)
                        }) else {
                            break;
                        };
                        values.push(expr.clone());
                    }
                    if values.len() == index.fields.len()
                        && selected
                            .as_ref()
                            .is_none_or(|(best, _)| index.name < best.name)
                    {
                        selected = Some((index, values));
                    }
                }
                if let Some((index, values)) = selected {
                    self.access = Path::Index {
                        name: index.name.clone(),
                        fields: index.fields.clone(),
                        values,
                    };
                }
            }
        }
        if !allow_scan && self.access == Path::Scan {
            return Err(invalid(
                "SQL requires an index: no exact primary-key or complete index equality path is proven",
            ));
        }
        Ok(self)
    }

    /// Bind the chosen access selectors. No SQL text is accepted at execution.
    pub fn access<'a>(&'a self, params: &'a Value) -> Result<Access<'a>> {
        self.validate_params(params)?;
        match &self.access {
            Path::Scan => Ok(Access::CollectionScan),
            Path::Key(expr) => match value(expr, params)? {
                Value::Null => Ok(Access::Empty),
                key => Ok(Access::PrimaryKey(key)),
            },
            Path::Index { name, values, .. } => {
                let mut components = Vec::new();
                for expr in values {
                    let v = value(expr, params)?;
                    if *v == Value::Null {
                        return Ok(Access::Empty);
                    }
                    components.push(v);
                }
                Ok(Access::IndexEquality {
                    index: name,
                    components,
                })
            }
        }
    }
}
