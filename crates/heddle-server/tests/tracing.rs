//! A line logged inside a node carries the fields of the kernel's
//! `tasklet.run` and `tasklet.step` spans and of Heddle's `heddle.node`.

mod common;

use std::sync::{Arc, Mutex};

use chrono::Utc;
use common::Harness;
use heddle_core::code::{compile_dag, Dag, Run, WorkflowAttrs};
use heddle_core::coordinator::RunRequest;
use heddle_core::definitions::LoadContext;
use heddle_core::server_config::ServerConfig;
use heddle_core::store::DagRunState;
use tasklet::step::StepResult;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id};
use tracing::{Event, Subscriber};
use tracing_subscriber::layer::{Context, Layer, SubscriberExt};
use tracing_subscriber::registry::LookupSpan;

/// Field name to value, as text.
#[derive(Clone, Debug, Default)]
struct Fields(Vec<(String, String)>);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0
            .push((field.name().to_string(), format!("{value:?}")));
    }
}

impl Fields {
    fn get(&self, name: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }
}

/// One captured event: its message and the spans it is in, root first.
#[derive(Clone, Debug)]
struct Line {
    message: String,
    spans: Vec<(String, Fields)>,
}

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<Line>>>);

impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for Capture {
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        attrs.record(&mut fields);
        if let Some(span) = ctx.span(id) {
            span.extensions_mut().insert(fields);
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let mut fields = Fields::default();
        event.record(&mut fields);
        let spans = ctx
            .event_scope(event)
            .map(|scope| {
                scope
                    .from_root()
                    .map(|s| {
                        let f = s.extensions().get::<Fields>().cloned().unwrap_or_default();
                        (s.name().to_string(), f)
                    })
                    .collect()
            })
            .unwrap_or_default();
        self.0.lock().unwrap().push(Line {
            message: fields.get("message").unwrap_or("").to_string(),
            spans,
        });
    }
}

#[tasklet::step]
async fn stamp(run: &Run) -> StepResult<()> {
    tracing::info!(day = %run.date(), "stamping the run");
    Ok(())
}

fn stamped() -> Dag {
    Dag::new().node(stamp).with_attrs(WorkflowAttrs {
        id: "traced",
        manual: true,
        crate_name: "test",
        ..WorkflowAttrs::DEFAULT
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_line_from_a_step_carries_the_run_step_and_node_fields() {
    let capture = Capture::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(capture.clone()))
        .unwrap();

    let registry = common::registry();
    let server = ServerConfig::default();
    let ctx = LoadContext {
        registry: &registry,
        server: &server,
        now: Utc::now(),
    };
    let wf = compile_dag(&stamped(), "code:test", &ctx, None)
        .workflow
        .unwrap();
    let h = Harness::start_with(&[], |_| {}, vec![wf], Default::default()).await;
    let (run, attempts) = h.run("traced", RunRequest::manual()).await;
    assert_eq!(run.state, DagRunState::Success);
    let node_run = attempts[0].node_run_id.to_string();

    let lines = capture.0.lock().unwrap().clone();
    let line = lines
        .iter()
        .find(|l| l.message == "stamping the run")
        .expect("the step's line was captured");
    let names: Vec<&str> = line.spans.iter().map(|(n, _)| n.as_str()).collect();
    let tail = &names[names.len().saturating_sub(3)..];
    assert_eq!(
        tail,
        ["tasklet.run", "tasklet.step", "heddle.node"],
        "{names:?}"
    );

    let span = |name: &str| &line.spans.iter().find(|(n, _)| n == name).unwrap().1;
    let node = span("heddle.node");
    assert_eq!(node.get("workflow"), Some("traced"));
    assert_eq!(node.get("node"), Some("stamp"));
    assert_eq!(node.get("run_id"), Some(run.id.to_string().as_str()));
    assert_eq!(node.get("node_run_id"), Some(node_run.as_str()));
    assert_eq!(node.get("attempt"), Some("1"));
    assert_eq!(
        span("tasklet.run").get("task_name"),
        Some(format!("\"nr:{node_run}\"").as_str())
    );
    assert_eq!(span("tasklet.step").get("attempt"), Some("1"));
    h.stop().await;
}
