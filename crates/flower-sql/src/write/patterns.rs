//! Schema::parse leaves string patterns to the host. Compile them at binding;
//! a forward DFA checks a parameter in linear time with no search allocation.

use alloc::{collections::BTreeMap, sync::Arc, vec::Vec};
use flower_sdk::{Result, Value, schema::Schema};
use regex_automata::{
    Input,
    dfa::{Automaton, dense},
    nfa::thompson,
};

use crate::invalid;

#[derive(Clone, Debug, Default)]
pub(super) struct Patterns {
    compiled: BTreeMap<&'static str, Arc<dense::DFA<Vec<u32>>>>,
    bytes: usize,
}

impl PartialEq for Patterns {
    fn eq(&self, other: &Self) -> bool {
        self.compiled.keys().eq(other.compiled.keys())
    }
}

impl Patterns {
    pub(super) fn is_empty(&self) -> bool {
        self.compiled.is_empty()
    }

    pub(super) fn compile(&mut self, schema: Schema) -> Result<()> {
        match schema {
            Schema::String {
                pattern: Some(text),
                ..
            } if !self.compiled.contains_key(text) => {
                // Both AST input and automaton construction are bounded, including
                // the aggregate memory kept across all patterns of a deployed plan.
                let remaining = (1024 * 1024usize).saturating_sub(self.bytes);
                if text.len() > 4096 || self.compiled.len() >= 64 || remaining == 0 {
                    return Err(invalid(
                        "SQL write schema exceeds the pattern compilation budget",
                    ));
                }
                let dfa = dense::Builder::new()
                    .configure(
                        dense::Config::new()
                            .dfa_size_limit(Some(remaining))
                            .determinize_size_limit(Some(1024 * 1024)),
                    )
                    .thompson(thompson::Config::new().nfa_size_limit(Some(1024 * 1024)))
                    .build(text)
                    .map_err(|_| {
                        invalid("SQL write pattern cannot be compiled within DFA limits")
                    })?;
                if dfa.memory_usage() > remaining {
                    return Err(invalid(
                        "SQL write schema exceeds the pattern compilation budget",
                    ));
                }
                self.bytes += dfa.memory_usage();
                self.compiled.insert(text, Arc::new(dfa));
            }
            Schema::Nullable { inner } | Schema::Array { element: inner } => {
                self.compile(*inner)?
            }
            Schema::Tuple { elements } => {
                for &element in elements {
                    self.compile(element)?;
                }
            }
            Schema::Object { fields } => {
                for field in fields {
                    self.compile(field.schema)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub(super) fn matches(&self, schema: Schema, value: &Value) -> bool {
        if self.compiled.is_empty() {
            return true;
        }
        match (schema, value) {
            (
                Schema::String {
                    pattern: Some(text),
                    ..
                },
                Value::String(value),
            ) => self.compiled[text]
                .try_search_fwd(&Input::new(value).earliest(true))
                .is_ok_and(|found| found.is_some()),
            (Schema::Nullable { inner }, value) if value != &Value::Null => {
                self.matches(*inner, value)
            }
            (Schema::Array { element }, Value::Array(values)) => {
                values.iter().all(|v| self.matches(*element, v))
            }
            (Schema::Tuple { elements }, Value::Array(values)) => elements
                .iter()
                .zip(values)
                .all(|(&s, v)| self.matches(s, v)),
            (Schema::Object { fields }, Value::Object(object)) => fields
                .iter()
                .all(|f| object.get(f.name).is_none_or(|v| self.matches(f.schema, v))),
            _ => true,
        }
    }
}
