use std::fmt;

use crate::base64;
use crate::ids::{CollectionId, TxId};

use super::{CollectionAddress, DbPrefix, InstantObject, ObjectPath, PathError, parse_id};

const INSTANT_MARKER: &str = "_v";
const RECORD_MARKER: &str = "i";
const TREE_ROOT_MARKER: &str = "r";
const NODE_MARKER: &str = "n";
/// Takes the place of the sequence number, which it can never be.
const SNAPSHOT_MARKER: &str = "s";
/// The number of hexadecimal digits of a sequence number.
const SEQUENCE_DIGITS: usize = 8;

pub(super) fn parse_object(path: &str) -> Option<Result<ObjectPath, PathError>> {
    let (db_prefix, suffix) = path.split_once(&format!("/{INSTANT_MARKER}/"))?;
    Some(parse_parts(path, db_prefix, suffix))
}

pub(super) fn write_body(
    f: &mut fmt::Formatter<'_>,
    collection: &CollectionAddress,
    instant: &TxId,
    object: &InstantObject,
    sequence: u32,
) -> fmt::Result {
    write_object(f, collection, instant, object)?;
    write!(f, "{sequence:0SEQUENCE_DIGITS$x}")
}

pub(super) fn write_snapshot_object(
    f: &mut fmt::Formatter<'_>,
    collection: &CollectionAddress,
    instant: &TxId,
    object: &InstantObject,
) -> fmt::Result {
    write_object(f, collection, instant, object)?;
    f.write_str(SNAPSHOT_MARKER)
}

fn write_object(
    f: &mut fmt::Formatter<'_>,
    collection: &CollectionAddress,
    instant: &TxId,
    object: &InstantObject,
) -> fmt::Result {
    write!(
        f,
        "{}{}/",
        instant_directory(collection.db_prefix(), instant),
        base64::encode(collection.id().as_bytes())
    )?;
    match object {
        InstantObject::Record => write!(f, "{RECORD_MARKER}/"),
        InstantObject::Node(None) => write!(f, "{TREE_ROOT_MARKER}/"),
        InstantObject::Node(Some(id)) => {
            write!(f, "{NODE_MARKER}/{}/", base64::encode(id.as_bytes()))
        }
    }
}

pub(super) fn directory(db_prefix: &str) -> String {
    format!("{db_prefix}/{INSTANT_MARKER}/")
}

pub(super) fn instant_directory(db_prefix: &str, instant: &TxId) -> String {
    format!(
        "{db_prefix}/{INSTANT_MARKER}/{}/",
        base64::encode(instant.as_bytes())
    )
}

fn parse_parts(source: &str, db_prefix: &str, suffix: &str) -> Result<ObjectPath, PathError> {
    let parse_error = || PathError::Parse(source.to_string());
    let parts: Vec<&str> = suffix.split('/').collect();
    let (instant, collection, object, sequence) = match parts.as_slice() {
        [instant, collection, RECORD_MARKER, sequence] => {
            (instant, collection, InstantObject::Record, sequence)
        }
        [instant, collection, TREE_ROOT_MARKER, sequence] => {
            (instant, collection, InstantObject::Node(None), sequence)
        }
        [instant, collection, NODE_MARKER, node, sequence] => (
            instant,
            collection,
            InstantObject::Node(Some(parse_id("node ID", node)?)),
            sequence,
        ),
        _ => return Err(parse_error()),
    };
    if db_prefix.is_empty() {
        return Err(parse_error());
    }
    let id: CollectionId = parse_id("collection ID", collection)?;
    Ok(ObjectPath::InstantBody {
        collection: CollectionAddress::from_db_prefix(DbPrefix::try_from(db_prefix)?, id),
        instant: parse_id("transaction ID", instant)?,
        object,
        sequence: parse_sequence(sequence)?,
    })
}

fn parse_sequence(value: &str) -> Result<u32, PathError> {
    let invalid = || PathError::InvalidComponent {
        component: "sequence number",
        value: value.to_string(),
    };
    // Only the canonical encoding is accepted, so that one body has one path.
    if value.len() != SEQUENCE_DIGITS
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(invalid());
    }
    u32::from_str_radix(value, 16).map_err(|_| invalid())
}
