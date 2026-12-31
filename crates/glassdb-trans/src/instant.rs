//! What the marks of an instant mean, and the state of the objects at it
//! (ADR-126, ADR-133).
//!
//! An instant is the commit of an instant identity. The mark of the instant on
//! an object tells each writer to take a side of the instant. The first change
//! after the instant keeps the instant body of the object, until the copy
//! identity of the mark has a final status.

mod body_cleanup;
mod mark_rules;
mod reader;

pub(crate) use body_cleanup::InstantBodyCleanup;
// Fixture: the mark rules over the stores of a unit test.
#[cfg(test)]
pub(crate) use mark_rules::marks_fixture;
pub(crate) use mark_rules::{KnownSide, MarkRules, MarkState};
pub(crate) use reader::{InstantDirectoryView, InstantNode, InstantReader, InstantState};
