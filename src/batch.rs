use std::{
    collections::HashMap,
    sync::{Arc, Mutex, OnceLock, PoisonError},
};

use tokio::sync::OnceCell;

use super::{AppError, Caller, JsonValue, Query, Target, call_error};

type LoadResult = async_graphql::Result<Arc<Vec<JsonValue>>>;

type VariantKey = (usize, usize);

#[derive(Default)]
pub(super) struct Loads(Mutex<HashMap<VariantKey, Group>>);

#[derive(Default)]
struct Group {
    current: Arc<Batch>,
    keys: HashMap<JsonValue, (Arc<Batch>, usize)>,
}

#[derive(Default)]
struct Batch {
    pending: Mutex<Vec<JsonValue>>,
    args: OnceLock<Vec<JsonValue>>,
    results: OnceCell<Vec<LoadResult>>,
}

impl Batch {
    fn enqueue(&self, args: &JsonValue, limit: usize) -> Option<usize> {
        let mut pending = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
        if self.args.get().is_some() || pending.len() == limit {
            return None;
        }
        let index = pending.len();
        pending.push(args.clone());
        Some(index)
    }
}

impl Loads {
    pub(super) async fn load(
        &self,
        caller: &Caller,
        target: &Target,
        variant: VariantKey,
        query: &Query,
        args: JsonValue,
    ) -> LoadResult {
        query.validate_args(&args).map_err(call_error)?;
        let (batch, index) = {
            let mut groups = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            let group = groups.entry(variant).or_default();
            if let Some(entry) = group.keys.get(&args) {
                entry.clone()
            } else {
                let batch_size = target.batch_size();
                let index = match group.current.enqueue(&args, batch_size) {
                    Some(index) => index,
                    None => {
                        let batch = Arc::new(Batch {
                            pending: Mutex::new(vec![args.clone()]),
                            ..Batch::default()
                        });
                        group.current = batch;
                        0
                    }
                };
                let entry = (Arc::clone(&group.current), index);
                group.keys.insert(args, entry.clone());
                entry
            }
        };
        let results = batch
            .results
            .get_or_init(|| async {
                // Adjacent resolvers may add keys before the source is first accessed.
                if target.batch_size() > 1 {
                    tokio::task::yield_now().await;
                }
                let args = {
                    let mut pending = batch.pending.lock().unwrap_or_else(PoisonError::into_inner);
                    batch.args.get_or_init(|| std::mem::take(&mut *pending))
                };
                match target.call_batch(caller, query, args).await {
                    Ok(results) => results
                        .into_iter()
                        .map(|result| result.map(Arc::new).map_err(call_error))
                        .collect(),
                    Err(error) => vec![Err(call_error(error)); args.len()],
                }
            })
            .await;
        results
            .get(index)
            .cloned()
            .ok_or_else(|| call_error(invalid_reply()))?
    }
}

pub(super) fn invalid_reply() -> AppError {
    AppError::BadGateway("Number of results does not match the number of package keys".into())
}
