// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

use super::{schema, store::Cut};
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::{Session, TableProvider, streaming::StreamingTable};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::{
    ExecutionPlan, stream::RecordBatchStreamAdapter, streaming::PartitionStream,
};
use futures::StreamExt;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

#[derive(Debug)]
pub(super) struct Table {
    cut: Cut,
    // DataFusion may poll streams on worker threads. Count actual reads, not planned ranges.
    reads: Arc<AtomicUsize>,
}

impl Table {
    pub(super) fn new(cut: Cut) -> Self {
        Self {
            cut,
            reads: Arc::default(),
        }
    }
    pub(super) fn reads(&self) -> usize {
        self.reads.load(Ordering::Relaxed)
    }
}

fn service_eq(expr: &Expr) -> Option<&str> {
    let Expr::BinaryExpr(e) = expr else {
        return None;
    };
    if e.op != Operator::Eq {
        return None;
    }
    let (column, literal) = match (&*e.left, &*e.right) {
        (Expr::Column(c), Expr::Literal(v, _)) | (Expr::Literal(v, _), Expr::Column(c)) => (c, v),
        _ => return None,
    };
    if column.name != "service" {
        return None;
    }
    match literal {
        ScalarValue::Utf8(v) | ScalarValue::Utf8View(v) | ScalarValue::LargeUtf8(v) => v.as_deref(),
        _ => None,
    }
}

#[async_trait]
impl TableProvider for Table {
    fn schema(&self) -> SchemaRef {
        schema()
    }
    fn table_type(&self) -> TableType {
        TableType::View
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(filters
            .iter()
            .map(|f| {
                if service_eq(f).is_some() {
                    TableProviderFilterPushDown::Inexact
                } else {
                    TableProviderFilterPushDown::Unsupported
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let part = Selected {
            cut: self.cut.clone(),
            key: filters.iter().find_map(service_eq).map(str::to_owned),
            reads: self.reads.clone(),
            schema: schema(),
        };
        let table = StreamingTable::try_new(schema(), vec![Arc::new(part)])?;
        // The range test only prunes segments; DataFusion applies the row predicate.
        table
            .scan(
                state,
                projection,
                &[],
                if filters.is_empty() { limit } else { None },
            )
            .await
    }
}

#[derive(Debug)]
struct Selected {
    cut: Cut,
    key: Option<String>,
    reads: Arc<AtomicUsize>,
    schema: SchemaRef,
}

impl PartitionStream for Selected {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let reads = self.reads.clone();
        let batches = self.cut.scan(self.key.as_deref()).map(move |loaded| {
            let (batch, _) = loaded.map_err(DataFusionError::External)?;
            let _ = reads.fetch_add(1, Ordering::Relaxed);
            Ok(batch)
        });
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), batches))
    }
}
