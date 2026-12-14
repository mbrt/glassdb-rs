use super::*;

// A second codec over a different decoded type, to prove a path used through
// the wrong typed store is an internal error.
struct Ints;

impl Codec for Ints {
    type Value = u64;
    type Parts = NoParts;
    fn decode(_path: &ObjectPath, bytes: &[u8]) -> Result<u64, StorageError> {
        let arr: [u8; 8] = bytes
            .try_into()
            .map_err(|_| StorageError::other("bad int"))?;
        Ok(u64::from_le_bytes(arr))
    }
    fn encode(_path: &ObjectPath, value: &u64) -> Result<Vec<u8>, StorageError> {
        Ok(value.to_le_bytes().to_vec())
    }
    fn size(_: &u64) -> usize {
        8
    }
    fn accepts(_: &ObjectPath) -> bool {
        true
    }
    fn name() -> &'static str {
        "integers"
    }
}

// ADR-108: a wrong list prefix is a GlassDB bug, so it is the store's own
// error and never reaches the backend.
#[tokio::test]
async fn a_wrong_list_prefix_is_an_internal_error() {
    let (store, log) = store_rec();
    assert!(matches!(
        store
            .list("p", None, backend::ListLimit::new(1).unwrap())
            .await,
        Err(StorageError::Other { .. })
    ));
    assert!(log.lock().unwrap().is_empty());
}

// A path used through a mismatched typed store is an internal error.
#[tokio::test]
async fn wrong_decoded_type_is_internal_error() {
    let store = CachedStore::new(
        Arc::new(MemoryBackend::new()),
        1 << 20,
        Timeline::new(),
        None,
    );
    let bytes = store.typed::<Bytes>();
    let ints = store.typed::<Ints>();
    create_value(&bytes, "p", v(b"abcd")).await;
    assert!(matches!(
        ints.read("p", Requirement::ANY).await,
        Err(StorageError::Other { .. })
    ));
}
