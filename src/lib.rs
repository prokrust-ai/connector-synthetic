use async_trait::async_trait;
use bytes::Bytes;
use connectrpc::ErrorCode;
use prokrust_connector_sdk::protocol::sha256_hex;
use prokrust_connector_sdk::wire::*;
use prokrust_connector_sdk::{
    AttemptContext, Failure, OriginalInput, OutputWriter, PartitionWriter, PartitionedSource,
    PlanDefinition, Result, SelectorSchemas, SourceDiscovery, make_selector, now,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

pub const CAPABILITIES: &[&str] = &[
    "probe",
    "browse",
    "inspect",
    "original-files",
    "atomic-source-snapshot",
    "source-byte-budget",
    "staged-byte-budget",
    "source-request-budget",
    "source-row-budget",
];
pub const SELECTOR_SCHEMA: &str = include_str!("../descriptor/selector-v1.json");
pub const CONNECTION_SCHEMA: &str = include_str!("../descriptor/connection-v1.json");
const HEADER: &str = "event_id,event_time,value\n";
const FIELDS: &[&str] = &["event_id", "event_time", "value"];
const GENERATOR: &str = "events-v1";
const CHUNK_ROWS: u64 = 256;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Config {
    seed: u32,
    partitions: u32,
    rows_per_partition: u32,
}

#[derive(Clone)]
pub struct Synthetic {
    config: Config,
    version: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct File {
    ordinal: u64,
    rows: u32,
    version: String,
}

impl Synthetic {
    pub fn new(config: Config) -> Result<Self> {
        if config.seed > 999_999
            || !(1..=100_000).contains(&config.partitions)
            || config.rows_per_partition > 100_000
        {
            return Err(Failure::invalid(
                "SOURCE_CONFIG_INVALID",
                "synthetic fixture configuration exceeds allowed bounds",
            ));
        }
        let identity = serde_json_canonicalizer::to_vec(&(GENERATOR, &config))
            .map_err(|_| Failure::invalid("SOURCE_CONFIG_INVALID", "invalid fixture identity"))?;
        Ok(Self {
            config,
            version: sha256_hex(&identity),
        })
    }

    pub fn schemas() -> Result<SelectorSchemas> {
        SelectorSchemas::new([("v1", SELECTOR_SCHEMA)])
    }

    fn record(&self, row: u64) -> String {
        let day = row % 28 + 1;
        let value = (u64::from(self.config.seed) + row) % 1_000_000;
        format!("event-{row:020},2026-01-{day:02}T00:00:00Z,{value:06}\n")
    }

    fn size(&self, rows: u32) -> u64 {
        HEADER.len() as u64 + self.record(0).len() as u64 * u64::from(rows)
    }
}

#[async_trait]
impl SourceDiscovery for Synthetic {
    async fn probe(&self, _context: &AttemptContext) -> Result<ProbeConnectionResponse> {
        Ok(ProbeConnectionResponse {
            usable: true,
            ..Default::default()
        })
    }

    async fn browse(
        &self,
        parent: Option<&Selector>,
        _page_size: u32,
        cursor: Bytes,
        context: &AttemptContext,
    ) -> Result<BrowseSourcesResponse> {
        if !cursor.is_empty() {
            return Err(Failure::invalid(
                "PAGE_TOKEN_INVALID",
                "synthetic source does not use a cursor",
            ));
        }
        let entries = if parent.is_none() {
            let selector = make_selector("v1", &json!({"dataset": "events"}))?;
            context.source_bytes(selector.canonical_json.len() as u64)?;
            vec![SourceEntry {
                display_name: "Events".into(),
                category: "fixture".into(),
                selector: selector.into(),
                selectable: true,
                ..Default::default()
            }]
        } else {
            vec![]
        };
        Ok(BrowseSourcesResponse {
            entries,
            ..Default::default()
        })
    }

    async fn inspect(
        &self,
        _selector: &Selector,
        context: &AttemptContext,
    ) -> Result<InspectSourceResponse> {
        let count = u64::from(self.config.partitions);
        let metadata = SourceMetadata {
            estimated_rows: Some(u64::from(self.config.rows_per_partition) * count),
            estimated_bytes: Some(self.size(self.config.rows_per_partition) * count),
            estimated_objects: Some(count),
            observed_at: now().into(),
            basis: "synthetic-generator-metadata".into(),
            ..Default::default()
        };
        let payload = serde_json::to_vec(&metadata)
            .map_err(|_| Failure::corrupted("fixture metadata serialization failed"))?;
        context.source_bytes(payload.len() as u64)?;
        Ok(InspectSourceResponse {
            detected_formats: vec!["csv".into()],
            metadata: metadata.into(),
            ..Default::default()
        })
    }
}

#[async_trait]
impl PartitionedSource for Synthetic {
    async fn plan(
        &self,
        input: &ExecutionInput,
        partitions: &mut PartitionWriter,
        context: &AttemptContext,
    ) -> Result<PlanDefinition> {
        let source_identity = format!("synthetic://{}/events", input.identity.connection.uid);
        let consistency = Consistency::AtomicSourceSnapshot.into();
        let snapshot_descriptor = self.version.as_bytes().to_vec();
        if !input
            .planning_options
            .accepted_consistency
            .contains(&consistency)
        {
            return Err(Failure::new(
                ErrorCode::FailedPrecondition,
                "SOURCE_VIEW_UNSUPPORTED",
                "fixture requires atomic snapshot consistency",
            ));
        }
        let source_view = match input.planning_options.required_source_view.as_option() {
            Some(view)
                if view.consistency == consistency
                    && view.source_identity == source_identity
                    && view.snapshot_descriptor == snapshot_descriptor =>
            {
                view.clone()
            }
            Some(_) => {
                return Err(Failure::new(
                    ErrorCode::FailedPrecondition,
                    "SOURCE_CHANGED",
                    "fixture source pin differs from the configured version",
                ));
            }
            None => SourceView {
                consistency,
                source_identity,
                snapshot_descriptor,
                resolved_at: now().into(),
                ..Default::default()
            },
        };
        let rows = self.config.rows_per_partition;
        for ordinal in 0..u64::from(self.config.partitions) {
            context.check()?;
            let descriptor = serde_json_canonicalizer::to_vec(&File {
                ordinal,
                rows,
                version: self.version.clone(),
            })
            .map_err(|_| Failure::corrupted("fixture partition serialization failed"))?;
            partitions
                .append(descriptor, Some(self.size(rows)), Some(u64::from(rows)))
                .await?;
        }
        Ok(PlanDefinition {
            source_view,
            output_kind: OutputKind::OriginalFiles,
            schema: None,
            max_parallelism: self.config.partitions,
            release_descriptor: Bytes::new(),
            projected_source_fields: FIELDS.iter().map(|field| (*field).to_owned()).collect(),
        })
    }

    async fn stage(
        &self,
        plan: &ScanPlan,
        partition: &Partition,
        output: &mut OutputWriter,
        context: &AttemptContext,
    ) -> Result<()> {
        let file: File = serde_json::from_slice(&partition.read_descriptor)
            .map_err(|_| Failure::corrupted("invalid fixture partition descriptor"))?;
        if file.version != self.version
            || file.ordinal != partition.ordinal
            || file.ordinal >= u64::from(self.config.partitions)
            || file.rows != self.config.rows_per_partition
            || plan.source_view.snapshot_descriptor != self.version.as_bytes()
        {
            return Err(Failure::new(
                ErrorCode::FailedPrecondition,
                "SOURCE_CHANGED",
                "fixture partition differs from the pinned source version",
            ));
        }
        let size = self.size(file.rows);
        context.require_source_capacity(size)?;
        let locator = format!(
            "{}/part-{:08}.csv",
            plan.source_view.source_identity, file.ordinal
        );
        let source_id = sha256_hex(format!("{locator}\0{}", file.version).as_bytes());
        let input = OriginalInput {
            source: SourceObject {
                source_id,
                original_locator: locator,
                version: file.version,
                original_size_bytes: Some(size),
                ..Default::default()
            },
            format: "csv".into(),
            compression: "none".into(),
        };
        let start = file.ordinal * u64::from(file.rows);
        let mut rows = start..start + u64::from(file.rows);
        output
            .original(
                input,
                Box::pin(async_stream::try_stream! {
                    context.source_bytes(HEADER.len() as u64)?;
                    context.source_rows(0)?;
                    yield Bytes::from_static(HEADER.as_bytes());
                    while !rows.is_empty() {
                        let end = rows.end.min(rows.start + CHUNK_ROWS);
                        let chunk: String = (rows.start..end).map(|row| self.record(row)).collect();
                        context.source_rows(end - rows.start)?;
                        context.source_bytes(chunk.len() as u64)?;
                        rows.start = end;
                        yield Bytes::from(chunk);
                    }
                }),
            )
            .await
    }

    async fn release(&self, _input: &ExecutionInput, _plan: Option<&ScanPlan>) -> Result<()> {
        // The fixture generator has no upstream session to release.
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixture_version_and_rows_are_stable_across_runtime_replicas() {
        let config = Config {
            seed: 42,
            partitions: 8,
            rows_per_partition: 16,
        };
        let first = Synthetic::new(config.clone()).unwrap();
        let second = Synthetic::new(config.clone()).unwrap();
        let changed = Synthetic::new(Config { seed: 43, ..config }).unwrap();
        assert_eq!(first.version, second.version);
        assert_ne!(first.version, changed.version);
        assert_eq!(first.record(31), second.record(31));
        assert_ne!(first.record(15), first.record(16));
        let rows = (0..u64::from(first.config.rows_per_partition))
            .map(|row| first.record(row))
            .collect::<String>();
        assert_eq!(
            first.size(first.config.rows_per_partition),
            (HEADER.len() + rows.len()) as u64
        );
    }
}
