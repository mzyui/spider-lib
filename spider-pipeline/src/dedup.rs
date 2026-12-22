//! Pipeline that drops duplicate items by selected fields.

use crate::pipeline::Pipeline;
use async_trait::async_trait;
use dashmap::DashSet;
use log::{debug, info};
use seahash::SeaHasher;
use serde_json::Value;
use spider_util::{error::PipelineError, item::ScrapedItem};
use std::collections::HashSet;
use std::hash::Hasher;
use std::marker::PhantomData;

/// Pipeline that filters duplicate items based on a configurable field set.
pub struct DeduplicationPipeline<I: ScrapedItem> {
    unique_fields: Vec<String>,
    seen_hashes: DashSet<u64>,
    _phantom: PhantomData<I>,
}

impl<I: ScrapedItem> DeduplicationPipeline<I> {
    /// Creates a new `DeduplicationPipeline` with a specified set of unique fields.
    pub fn new<F, S>(unique_fields: F) -> Self
    where
        F: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let unique_fields: Vec<String> = unique_fields
            .into_iter()
            .map(|field| field.as_ref().to_string())
            .collect();
        info!(
            "Initializing DeduplicationPipeline with unique fields: {:?}",
            unique_fields
        );
        DeduplicationPipeline {
            unique_fields,
            seen_hashes: DashSet::new(),
            _phantom: PhantomData,
        }
    }

    /// Generates a hash for an item based on its unique fields.
    fn generate_hash(&self, item: &I) -> Result<u64, PipelineError> {
        let item_value = item.to_json_value();
        let mut hasher = SeaHasher::new();

        if let Some(map) = item_value.as_object() {
            for field_name in &self.unique_fields {
                if let Some(value) = map.get(field_name) {
                    hasher.write(field_name.as_bytes());

                    if let Some(str_val) = value.as_str() {
                        hasher.write(str_val.as_bytes());
                    } else {
                        hasher.write(value.to_string().as_bytes());
                    };
                } else {
                    hasher.write(field_name.as_bytes());
                    hasher.write("".as_bytes());
                }
            }
        } else {
            return Err(PipelineError::ItemError(
                "Item for deduplication must be a JSON object.".to_string(),
            ));
        }
        Ok(hasher.finish())
    }
}

#[async_trait]
impl<I: ScrapedItem> Pipeline<I> for DeduplicationPipeline<I> {
    fn name(&self) -> &str {
        "DeduplicationPipeline"
    }

    async fn process_item(&self, item: I) -> Result<Option<I>, PipelineError> {
        debug!("DeduplicationPipeline processing item.");

        let item_hash = self.generate_hash(&item)?;

        if self.seen_hashes.insert(item_hash) {
            debug!("Unique item, passing through: {:?}", item);
            Ok(Some(item))
        } else {
            debug!("Duplicate item detected, dropping: {:?}", item);
            Ok(None)
        }
    }

    async fn get_state(&self) -> Result<Option<Value>, PipelineError> {
        let hashes: HashSet<u64> = self.seen_hashes.iter().map(|r| *r).collect();
        let state = serde_json::to_value(hashes).map_err(|e| {
            PipelineError::Other(format!("Failed to serialize deduplication state: {}", e))
        })?;
        Ok(Some(state))
    }

    async fn restore_state(&self, state: Value) -> Result<(), PipelineError> {
        let hashes: HashSet<u64> = serde_json::from_value(state).map_err(|e| {
            PipelineError::Other(format!("Failed to deserialize deduplication state: {}", e))
        })?;

        self.seen_hashes.clear();
        for hash in hashes {
            self.seen_hashes.insert(hash);
        }

        info!(
            "Restored {} seen items in DeduplicationPipeline.",
            self.seen_hashes.len()
        );

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::Pipeline;
    use std::any::Any;

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct TestItem {
        url: String,
        title: String,
    }

    impl TestItem {
        fn new(url: &str, title: &str) -> Self {
            Self {
                url: url.to_string(),
                title: title.to_string(),
            }
        }
    }

    impl ScrapedItem for TestItem {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn box_clone(&self) -> Box<dyn ScrapedItem + Send + Sync> {
            Box::new(self.clone())
        }

        fn to_json_value(&self) -> Value {
            serde_json::json!({ "url": self.url, "title": self.title })
        }
    }

    #[tokio::test]
    async fn unique_items_pass_and_duplicates_are_dropped() {
        let pipeline = DeduplicationPipeline::<TestItem>::new(["url"]);

        let first = pipeline
            .process_item(TestItem::new("https://example.com/1", "One"))
            .await
            .expect("first item processes");
        assert_eq!(first, Some(TestItem::new("https://example.com/1", "One")));

        let duplicate = pipeline
            .process_item(TestItem::new("https://example.com/1", "One again"))
            .await
            .expect("duplicate item processes");
        assert_eq!(duplicate, None);

        let other = pipeline
            .process_item(TestItem::new("https://example.com/2", "One"))
            .await
            .expect("distinct item processes");
        assert_eq!(other, Some(TestItem::new("https://example.com/2", "One")));
    }

    #[tokio::test]
    async fn restored_state_still_drops_seen_items() {
        let pipeline = DeduplicationPipeline::<TestItem>::new(["url"]);
        pipeline
            .process_item(TestItem::new("https://example.com/1", "One"))
            .await
            .expect("item processes");

        let state = pipeline
            .get_state()
            .await
            .expect("state serializes")
            .expect("state is present");

        let restored = DeduplicationPipeline::<TestItem>::new(["url"]);
        restored
            .restore_state(state)
            .await
            .expect("state restores");

        let duplicate = restored
            .process_item(TestItem::new("https://example.com/1", "One"))
            .await
            .expect("duplicate item processes");
        assert_eq!(duplicate, None);
    }
}
