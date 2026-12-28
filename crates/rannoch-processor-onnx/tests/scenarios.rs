//! FR-RANNOCH-121's scenarios (`@criterion-FR-RANNOCH-121-c1` to `-c6`) over the processors of
//! this crate, registered by the app and wired by its flow files, run over the real store and
//! queue; and the test app of `tests/app`, built with and without the onnx feature. c3 and c6 run
//! with the `tract` feature, c5 without it. c5 and c6 embed with the fixture model2vec model of
//! `tests/fixtures/model2vec`, which `tests/fixtures/generate.rs` writes; no scenario reaches the
//! network.
//!
//! The settings load once in a process, so every app here reads the same flow files: add, embed
//! and classify, each followed by a processor that gives back what it is given. Every app
//! registers all six.
//!
//! Every test runs with the clock frozen (`#[tokio::test(start_paused = true)]`): a wait sleeps on
//! tokio's time, which auto-advances while the app's tasks wait, and the blocking calls
//! (`Rannoch::shutdown`, `Queue::join`) run through `spawn_blocking`. The two scenarios of
//! `clock.feature` read the crate's code and tests for that.

use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use std::{fs, process::Command};

use tokio::sync::mpsc::{self, UnboundedSender};

use rannoch_core::forgr::_events;
use rannoch_core::{Append, Config, Rannoch, clock};
use rannoch_events::Events;
use rannoch_flow::Wired;
use rannoch_processor::{Processor, Registry};
use rannoch_processor_onnx::{Classify, Embed, Infer, Label, Model, Vector};
use rannoch_queue::{Flows, Queue, Settings};
use rannoch_store::{Opened, Store};
use rusqlite::Connection;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use uuid::Uuid;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const ADD: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/models/add.onnx");
const MODEL: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/model2vec");
const TEXTS: [&str; 5] = [
    "the app crashes when I click save",
    "how do I export my notes?",
    "thank you, this tool is wonderful",
    "Rannoch keeps every event forever.",
    "a b c",
];
const LABELS: [(&str, &str); 3] = [
    ("bug", "the app crashed with an error and is broken"),
    ("question", "how do I do this, can you explain"),
    ("praise", "thank you, this is great and I love it"),
];

/// The flow files every app here reads, each a step and the processor that follows it.
const FLOWS: [(&str, &str); 3] = [
    (
        "add",
        r#"{"name": "add", "steps": [{"do": "add", "next": "sum"}, {"do": "sum"}]}"#,
    ),
    (
        "embed",
        r#"{"name": "embed", "steps": [{"do": "embed", "next": "vector"}, {"do": "vector"}]}"#,
    ),
    (
        "classify",
        r#"{"name": "classify", "steps": [{"do": "classify", "next": "label"}, {"do": "label"}]}"#,
    ),
];

fn tmp(name: &str) -> PathBuf {
    Path::new(env!("CARGO_TARGET_TMPDIR")).join(name)
}

fn ready(path: &Path) -> Result<Connection> {
    let Opened::Ready(conn) = rannoch_store::open(path, &rannoch_core::migrator())? else {
        return Err("migrations pending".into());
    };
    Ok(conn)
}

/// Writes the flow files and loads settings naming their folder, once for the process.
fn settings() -> std::result::Result<(), String> {
    static DONE: OnceLock<std::result::Result<(), String>> = OnceLock::new();
    let write = || -> Result<()> {
        let dir = tmp("flows");
        drop(fs::remove_dir_all(&dir));
        fs::create_dir_all(&dir)?;
        for (name, flow) in FLOWS {
            fs::write(dir.join(format!("{name}.json")), flow)?;
        }
        let settings = tmp("app.toml");
        fs::write(&settings, format!("[flow]\ndir = '{}'\n", dir.display()))?;
        Ok(rannoch_settings::load(&settings)?)
    };
    let done = DONE.get_or_init(|| write().map_err(|e| e.to_string()));
    done.clone()
}

/// A processor that gives back what it is given: the processor that follows each step here.
struct Keep<T>(PhantomData<fn(T) -> T>);

impl<T: Serialize + DeserializeOwned + 'static> Processor for Keep<T> {
    type Input = T;
    type Output = T;
    fn up(&self, input: T, _: Uuid) -> std::result::Result<T, String> {
        Ok(input)
    }
    fn down(&self, _: T, _: Uuid) -> std::result::Result<(), String> {
        Ok(())
    }
}

/// The model2vec model this build embeds with: the fixture's own, or for the `tract` feature,
/// which cannot load it, its export to the target dir as `<name>.onnx`.
#[cfg_attr(
    not(feature = "tract"),
    expect(
        clippy::unnecessary_wraps,
        reason = "the tract build's export can fail"
    )
)]
fn text_model(name: &str) -> Result<PathBuf> {
    #[cfg(feature = "tract")]
    return export(Path::new(MODEL), &tmp(&format!("{name}.onnx")));
    #[cfg(not(feature = "tract"))]
    {
        let _ = name;
        Ok(Path::new(MODEL).join("onnx/model.onnx"))
    }
}

/// The app's processors: add over the Add model; embed, and classify choosing among `labels`,
/// each over the model2vec model `model`; and the processor that follows each.
fn registry(model: &Path, labels: &[(&str, &str)]) -> Result<Registry<u16>> {
    let tokenizer = fs::read_to_string(Path::new(MODEL).join("tokenizer.json"))?;
    let embed = || -> Result<Embed> { Ok(Embed::new(Model::open(model)?, &tokenizer)?) };
    let mut registry = Registry::default();
    registry.register("add", 10, Infer::new(Model::open(Path::new(ADD))?))?;
    registry.register(
        "sum",
        11,
        Keep::<std::collections::BTreeMap<String, f64>>(PhantomData),
    )?;
    registry.register("embed", 20, embed()?)?;
    registry.register("vector", 21, Keep::<Vector>(PhantomData))?;
    registry.register("classify", 30, Classify::new(embed()?, labels)?)?;
    registry.register("label", 31, Keep::<Label>(PhantomData))?;
    Ok(registry)
}

/// The app: its database, the queue's signal, rannoch, the queue, and its wired processors.
struct App(
    Connection,
    UnboundedSender<()>,
    Rannoch<u16, Value>,
    Queue,
    Arc<Wired<u16, Value>>,
);

impl App {
    /// The app over a fresh store, every migration applied by opening rannoch once; its embed
    /// and classify over the model2vec model `model`, classify choosing among `labels`.
    async fn start(name: &str, model: &Path, labels: &[(&str, &str)]) -> Result<Self> {
        settings()?;
        drop(fs::remove_dir_all(tmp(name)));
        fs::create_dir_all(tmp(name))?;
        let path = tmp(name).join("store.db");
        let store = Arc::new(Store::new(path.clone(), rannoch_core::migrator()));
        let config = |append| Config {
            store: Some(store.clone()),
            append,
            ..Config::default()
        };
        let migrated = Rannoch::<u16, Value>::open(config(None))?;
        tokio::task::spawn_blocking(move || migrated.shutdown()).await?;
        let wired = Arc::new(Wired::read(registry(model, labels)?)?);
        let (signal, wake) = mpsc::unbounded_channel();
        let events = Events::new(ready(&path)?, signal.clone());
        let rannoch = Rannoch::open(config(Some(Arc::new(events) as Arc<dyn Append<_, _>>)))?;
        let (flows, settings) = (wired.clone(), Settings::new(Duration::from_millis(100)));
        let queue = Queue::start(ready(&path)?, wake, rannoch.sender(), flows, settings);
        Ok(App(ready(&path)?, signal, rannoch, queue, wired))
    }

    /// The (ty, status, data) of every row about an event of `ty` with `data`, from the app's
    /// forgr factory, once `ended` holds of them.
    async fn ran(
        &self,
        ty: i64,
        data: &Value,
        ended: impl Fn(&[(i64, i64, Value)]) -> bool,
    ) -> Result<Vec<(i64, i64, Value)>> {
        let id = clock::new_id().to_string();
        let row = _events::factory().id(id.clone()).ty(ty);
        row.data(data.to_string()).status(0).insert(&self.0)?;
        self.1.send(())?;
        let sql = "SELECT ty, status, data FROM _events WHERE source = ?1 ORDER BY id";
        let (mut select, start) = (self.0.prepare(sql)?, clock::elapsed());
        loop {
            let rows = select.query_map([&id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
            let rows: Vec<(i64, i64, String)> = rows.collect::<rusqlite::Result<_>>()?;
            let row = |r: (i64, i64, String)| Ok((r.0, r.1, serde_json::from_str(&r.2)?));
            let rows = rows.into_iter().map(row).collect::<Result<Vec<_>>>()?;
            if ended(&rows) {
                return Ok(rows);
            }
            assert!(start.elapsed() < Duration::from_secs(10), "{ty} {data} ran");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// The (ty, data) of every next sent about an event of `ty` with `data` once its step has
    /// sent its 2, which carries nothing, and the processor that follows it has its event.
    async fn hand(&self, ty: i64, data: &Value) -> Result<Vec<(i64, Value)>> {
        let ended = |r: &(i64, i64, Value)| r.1 == -1 || (r.1 == 0 && r.0 != ty);
        let rows = self.ran(ty, data, |rows| rows.iter().any(ended)).await?;
        assert!(
            rows.iter().any(|r| r.1 == 2 && r.2.is_null()),
            "{ty} {data}: {rows:?}"
        );
        Ok(rows
            .into_iter()
            .filter(|r| r.1 == 0)
            .map(|r| (r.0, r.2))
            .collect())
    }

    /// The data of the -1 the step for `ty` sends about `data`, which must send no next and no
    /// 2; a row of `ty` at 0 is the queue's retry.
    #[cfg(not(feature = "tract"))]
    async fn failed(&self, ty: i64, data: &Value) -> Result<Value> {
        let rows = self
            .ran(ty, data, |rows| rows.iter().any(|r| r.1 == -1))
            .await?;
        let sent = |r: &(i64, i64, Value)| r.1 == 2 || (r.1 == 0 && r.0 != ty);
        assert!(!rows.iter().any(sent), "{ty} {data}: {rows:?}");
        let failed = rows.into_iter().find(|r| r.1 == -1);
        Ok(failed.ok_or("no -1")?.2)
    }

    /// The `field` of the one next the step for `ty` sends about `text`.
    async fn ask(&self, ty: i64, text: &str, field: &str) -> Result<Value> {
        let next = self.hand(ty, &json!({ "text": text })).await?;
        Ok(next.first().map_or(Value::Null, |n| n.1[field].clone()))
    }

    /// Shuts rannoch down, then joins the queue: both block, so they run through
    /// `spawn_blocking`.
    async fn stop(self) -> Result<()> {
        let App(_, signal, rannoch, queue, _) = self;
        drop(signal);
        tokio::task::spawn_blocking(move || rannoch.shutdown()).await?;
        assert_eq!(
            tokio::task::spawn_blocking(move || queue.join()).await?,
            Ok(())
        );
        Ok(())
    }

    /// The `field` of the one next the step for `ty` sends about each of `texts`, in order.
    async fn ask_each(&self, ty: i64, texts: &[&str], field: &str) -> Result<Vec<Value>> {
        let mut answers = Vec::new();
        for text in texts {
            answers.push(self.ask(ty, text, field).await?);
        }
        Ok(answers)
    }
}

/// Runs cargo with `args` on the test app of `tests/app`, the workspace's Cargo.lock copied in:
/// its stdout, or its stderr as the error.
fn cargo(args: &[&str]) -> Result<String> {
    let app = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/app");
    fs::copy(app.join("../../../../Cargo.lock"), app.join("Cargo.lock"))?;
    let mut cargo = Command::new(std::env::var("CARGO").unwrap_or_else(|_| "cargo".into()));
    cargo.current_dir(app).args(args);
    let out = cargo.env("CARGO_TARGET_DIR", tmp("app-target")).output()?;
    if !out.status.success() {
        return Err(String::from_utf8(out.stderr)?.into());
    }
    Ok(String::from_utf8(out.stdout)?)
}

#[tokio::test(start_paused = true)]
async fn a_flow_step_runs_a_local_model() -> Result<()> {
    // Given an app that does not enable the onnx feature
    // When the app is built
    // Then rannoch-processor-onnx is not built
    let tree = |more: &[&str]| cargo(&[&["tree", "-p", "app", "-e", "normal"], more].concat());
    assert!(!tree(&[])?.contains("rannoch-processor-onnx v"));
    let control = tree(&["--features", "onnx"])?;
    assert!(control.contains("rannoch-processor-onnx v"), "{control}");

    // Given an app that enables the onnx feature, with a flow whose steps name embed and
    // classify on text
    // When the app is built
    // Then the build succeeds
    cargo(&["build", "-q", "-p", "app", "--features", "onnx"])?;
    let mut app = Command::new(tmp("app-target/debug/app"));
    let app = app.current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/app"));
    let ran = String::from_utf8(app.output()?.stdout)?;
    assert_eq!(
        ran.lines().collect::<Vec<_>>(),
        ["20 true", "30 true"],
        "{ran}"
    );

    // Given an app that enables the onnx feature, built with a flow whose step runs the
    // one-node Add model, kept as a local file
    let name = "runs_a_local_model";
    let app = App::start(name, &text_model(name)?, &LABELS).await?;
    assert!(app.4.flow(10).is_some());

    // When the queue hands rannoch-processor an event whose inputs are 2.5 and 4.0
    // Then the step's next carries the sum 6.5
    let nexts = app.hand(10, &json!({ "a": 2.5, "b": 4.0 })).await?;
    assert_eq!(nexts, [(11, json!({ "y": 6.5 }))]);
    app.stop().await
}

#[cfg(not(feature = "tract"))]
#[tokio::test(start_paused = true)]
async fn a_flow_embeds_and_classifies_text_with_a_local_model() -> Result<()> {
    // Given an app that enables the onnx feature, built with flows whose steps embed and
    // classify text with the fixture model2vec model, kept as a local file, classify's labels
    // being bug, question and praise, each with a description
    let name = "embeds_and_classifies";
    let app = App::start(name, &text_model(name)?, &LABELS).await?;

    // When the queue hands rannoch-processor an event to embed a text, twice
    // Then each next carries a vector of 8 numbers, identical both times
    let once = app.ask(20, TEXTS[0], "vector").await?;
    assert_eq!(once.as_array().map(Vec::len), Some(8));
    assert_eq!(app.ask(20, TEXTS[0], "vector").await?, once);

    // When the queue hands rannoch-processor an event to embed a different text
    // Then its vector differs
    assert_ne!(app.ask(20, TEXTS[1], "vector").await?, once);

    // When the queue hands rannoch-processor events to classify 'the app crashes when I click
    // save', 'how do I export my notes?' and 'thank you, this tool is wonderful'
    // Then the nexts carry bug, question and praise
    let labels = app.ask_each(30, &TEXTS[..3], "label").await?;
    assert_eq!(labels, ["bug", "question", "praise"]);
    app.stop().await
}

#[cfg(feature = "tract")]
#[tokio::test(start_paused = true)]
async fn a_local_model_gives_the_same_answers_through_tract_as_through_ort() -> Result<()> {
    // Given an app that enables the onnx feature with the tract feature, built with a flow
    // whose step runs the one-node Add model, kept as a local file
    let name = "same_answers";
    let app = App::start(name, &text_model(name)?, &LABELS).await?;

    // When the queue hands rannoch-processor events whose inputs are (2.5, 4.0), (-1.0, 0.25),
    // (1e6, 3.0) and (0, 0)
    // Then each step's next carries the sum of its two inputs, the same answer the ort build
    // gives
    for (a, b) in [(2.5f32, 4.0f32), (-1.0, 0.25), (1e6, 3.0), (0.0, 0.0)] {
        let nexts = app.hand(10, &json!({ "a": a, "b": b })).await?;
        let by_ort = ort(Path::new(ADD), vec![("a", vec![a]), ("b", vec![b])])?[0];
        assert_eq!(by_ort, a + b, "{a} + {b} through ort");
        assert_eq!(nexts, [(11, json!({ "y": by_ort }))], "{a} + {b}");
    }
    app.stop().await
}

/// The first output of `model` through ort on `inputs`: what the onnx feature's build gives.
#[cfg(feature = "tract")]
fn ort<T: ort::tensor::PrimitiveTensorElementType + std::fmt::Debug + Clone + 'static>(
    model: &Path,
    inputs: Vec<(&'static str, Vec<T>)>,
) -> Result<Vec<f32>> {
    let mut session = ort::session::Session::builder()?.commit_from_file(model)?;
    let tensor = |(k, v): (_, Vec<T>)| Ok((k, ort::value::Tensor::from_array(([v.len()], v))?));
    let inputs: ort::Result<Vec<_>> = inputs.into_iter().map(tensor).collect();
    let outputs = session.run(inputs?)?;
    Ok(outputs[0].try_extract_tensor::<f32>()?.1.to_vec())
}

/// The model2vec model in `model` as a Loop-free export, written from its `model.safetensors`
/// with tract-onnx's protobuf types to `path`: Gather of its embeddings matrix by `input_ids`,
/// `ReduceMean` over the tokens, then `ReduceL2` and Div, as its config's normalize asks; opset
/// 13.
#[cfg(feature = "tract")]
#[expect(clippy::field_reassign_with_default)]
fn export(model: &Path, path: &Path) -> Result<PathBuf> {
    use tract_onnx::pb::tensor_shape_proto::{Dimension, dimension::Value::DimParam};
    use tract_onnx::pb::{attribute_proto::AttributeType, tensor_proto::DataType, *};
    let bytes = fs::read(model.join("model.safetensors"))?;
    let n = 8 + usize::try_from(u64::from_le_bytes(bytes[..8].try_into()?))?;
    let header: Value = serde_json::from_slice(&bytes[8..n])?;
    let ints = |k: &str| serde_json::from_value::<Vec<i64>>(header["embeddings"][k].clone());
    let (dims, at) = (ints("shape")?, ints("data_offsets")?);
    let at = |i: usize| usize::try_from(at[i]).map(|o| n + o);
    // Gather's axis 0 and the reductions' keepdims 1 are ONNX's defaults.
    let axes = |axis: i64| AttributeProto {
        name: "axes".into(),
        ints: vec![axis],
        r#type: AttributeType::Ints as i32,
        ..AttributeProto::default()
    };
    let node = |op: &str, input: &str, out: &str, attribute| NodeProto {
        input: input.split(' ').map(str::to_owned).collect(),
        output: vec![out.into()],
        op_type: op.into(),
        attribute,
        ..NodeProto::default()
    };
    let mut dim = Dimension::default();
    dim.value = Some(DimParam("n".into()));
    let shape = Some(TensorShapeProto { dim: vec![dim] });
    let elem_type = DataType::Int64 as i32;
    let tensor = type_proto::Tensor { elem_type, shape };
    let mut ty = TypeProto::default();
    ty.value = Some(type_proto::Value::TensorType(tensor));
    let input_ids = ValueInfoProto {
        name: "input_ids".into(),
        r#type: Some(ty),
        ..ValueInfoProto::default()
    };
    let mut y = ValueInfoProto::default();
    y.name = "y".into();
    let graph = GraphProto {
        node: vec![
            node("Gather", "E input_ids", "g", vec![]),
            node("ReduceMean", "g", "m", vec![axes(0)]),
            node("ReduceL2", "m", "nrm", vec![axes(1)]),
            node("Div", "m nrm", "y", vec![]),
        ],
        initializer: vec![TensorProto {
            dims,
            data_type: DataType::Float as i32,
            name: "E".into(),
            raw_data: bytes[at(0)?..at(1)?].to_vec(),
            ..TensorProto::default()
        }],
        input: vec![input_ids],
        output: vec![y],
        ..GraphProto::default()
    };
    let mut opset = OperatorSetIdProto::default();
    opset.version = 13;
    let model = ModelProto {
        ir_version: 8,
        opset_import: vec![opset],
        graph: Some(graph),
        ..ModelProto::default()
    };
    fs::write(path, prost::Message::encode_to_vec(&model))?;
    Ok(path.to_owned())
}

/// The word-piece ids of `text`, as the onnx feature's build feeds them, for the ort reference.
#[cfg(feature = "tract")]
fn ids(vocab: &Value, text: &str) -> Vec<i64> {
    let pad = |c: char| {
        let space = c.is_ascii_punctuation().then_some(' ');
        [space, Some(c), space].into_iter().flatten()
    };
    let (spaced, mut ids): (String, _) =
        (text.to_lowercase().chars().flat_map(pad).collect(), vec![]);
    for word in spaced.split_whitespace() {
        let chars: Vec<char> = word.chars().collect();
        let (mut start, mut pieces) = (0, Vec::new());
        while start < chars.len() {
            let piece = (start + 1..=chars.len()).rev().find_map(|end| {
                let s: String = chars[start..end].iter().collect();
                let s = if start > 0 { format!("##{s}") } else { s };
                vocab[s.as_str()].as_i64().map(|id| (id, end))
            });
            let Some((id, end)) = piece else {
                pieces.clear();
                break;
            };
            pieces.push(id);
            start = end;
        }
        ids.extend(pieces);
    }
    ids
}

#[cfg(feature = "tract")]
#[tokio::test(start_paused = true)]
async fn a_tract_build_runs_the_model_shipped_as_an_export_tract_can_load() -> Result<()> {
    // Given the fixture model2vec model shipped as a Loop-free export, Gather and ReduceMean
    // with the L2 step its config's normalize asks for, kept as a local file
    let (model, name) = (Path::new(MODEL), "tract_build");
    let export = text_model(name)?;
    // And one app built with the onnx feature and one built with the tract feature, each with
    // flows that embed and classify text with that export
    let tokenizer = fs::read_to_string(model.join("tokenizer.json"))?;
    let app = App::start(name, &export, &LABELS).await?;
    let vocab = serde_json::from_str::<Value>(&tokenizer)?["model"]["vocab"].take();
    let unit = |v: Vec<f32>| {
        let n = v.iter().map(|x| f64::from(*x).powi(2)).sum::<f64>().sqrt();
        v.into_iter().map(|x| f64::from(x) / n).collect::<Vec<_>>()
    };
    let by_ort = |text: &str| ort(&export, vec![("input_ids", ids(&vocab, text))]).map(unit);
    let close = |a: &[f64], b: &[f64]| {
        a.len() == b.len() && a.iter().zip(b).all(|(x, y)| (x - y).abs() < 1e-5)
    };

    // When each is handed the same five texts to embed
    // Then the two builds' vectors give the same answers, as the original model gives through ort
    for text in TEXTS {
        let tract: Vec<f64> = serde_json::from_value(app.ask(20, text, "vector").await?)?;
        let original = vec![("input_ids", ids(&vocab, text)), ("offsets", vec![0])];
        let original = unit(ort(&model.join("onnx/model.onnx"), original)?);
        assert_eq!(tract.len(), 8);
        assert!(close(&tract, &by_ort(text)?), "{text}: tract and ort");
        assert!(close(&tract, &original), "{text}: the original through ort");
    }

    // When each is handed 'the app crashes when I click save', 'how do I export my notes?' and
    // 'thank you, this tool is wonderful' to classify
    // Then both give bug, question and praise
    let labels = app.ask_each(30, &TEXTS[..3], "label").await?;
    assert_eq!(labels, ["bug", "question", "praise"]);
    let about = LABELS.map(|(l, d)| by_ort(d).map(|v| (l, v)));
    let about = about.into_iter().collect::<Result<Vec<_>>>()?;
    for (text, want) in TEXTS[..3].iter().zip(["bug", "question", "praise"]) {
        let v = by_ort(text)?;
        let cos = |l: &[f64]| v.iter().zip(l).map(|(a, b)| a * b).sum::<f64>();
        let best = about.iter().max_by(|a, b| cos(&a.1).total_cmp(&cos(&b.1)));
        assert_eq!(best.map(|b| b.0), Some(want), "the ort build on {text}");
    }
    app.stop().await
}

/// Not a scenario: #109. A text that is missing, or not a string, fails the step that embeds or
/// classifies it.
#[cfg(not(feature = "tract"))]
#[tokio::test(start_paused = true)]
async fn a_text_that_is_missing_or_not_a_string_fails_its_step() -> Result<()> {
    // Given an app whose flows embed and classify text with the fixture model2vec model
    let name = "a_text_that_is_missing";
    let app = App::start(name, &text_model(name)?, &LABELS).await?;

    // When an event to embed holds no text, and an event to classify holds a number as its text
    // Then each one's -1 is serde's message, and no next is sent
    let embed = app.failed(20, &json!({})).await?;
    assert_eq!(embed, json!("missing field `text`"));
    let classify = app.failed(30, &json!({ "text": 5 })).await?;
    let said = "invalid type: integer `5`, expected a string";
    assert_eq!(classify, json!(said));
    app.stop().await
}

/// Not a scenario: #109. A text none of whose words is in the vocabulary fails its step.
#[cfg(not(feature = "tract"))]
#[tokio::test(start_paused = true)]
async fn a_text_with_no_word_in_the_vocabulary_fails_its_step() -> Result<()> {
    // Given an app whose flows embed and classify text with the fixture model2vec model
    let name = "a_text_with_no_word";
    let app = App::start(name, &text_model(name)?, &LABELS).await?;

    // When an event to embed holds a text none of whose words is in the fixture's vocabulary
    // Then its -1 says so, and no next is sent
    let embed = app.failed(20, &json!({ "text": "zzz qqq" })).await?;
    let said = "no word of the text is in the vocabulary";
    assert_eq!(embed, json!(said));
    app.stop().await
}

/// Not a scenario: #109. Classify with no labels fails its step.
#[cfg(not(feature = "tract"))]
#[tokio::test(start_paused = true)]
async fn classify_with_no_labels_fails_its_step() -> Result<()> {
    // Given an app whose classify, over the fixture model2vec model, has no labels
    let name = "classify_with_no_labels";
    let app = App::start(name, &text_model(name)?, &[]).await?;

    // When an event to classify a text is handed over
    // Then its -1 says classify has no labels, and no next is sent
    let classify = app.failed(30, &json!({ "text": TEXTS[0] })).await?;
    assert_eq!(classify, json!("classify has no labels"));
    app.stop().await
}

/// Every `.rs` file of rannoch-processor-onnx's code and tests, the test app and the fixture
/// generator among them, with its path.
fn sources() -> std::io::Result<Vec<(PathBuf, String)>> {
    let crate_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let (mut dirs, mut files) = (vec![crate_dir.join("src"), crate_dir.join("tests")], vec![]);
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(dir)? {
            let path = entry?.path();
            if path.is_dir() {
                dirs.push(path);
            } else if path.extension().is_some_and(|e| e == "rs") {
                let text = fs::read_to_string(&path)?;
                files.push((path, text));
            }
        }
    }
    Ok(files)
}

#[tokio::test(start_paused = true)]
async fn rannoch_processor_onnx_calls_no_real_time_function() -> Result<()> {
    // Given rannoch-processor-onnx's code and tests
    let files = sources()?;
    assert!(files.len() >= 4, "{files:?}");

    // When they are read for a call to any real-time function; the opening paren is added here,
    // so this list is not itself a call
    let names = [
        "thread::sleep",
        "thread::spawn",
        "recv_timeout",
        "Instant::now",
        "SystemTime::now",
        "Timestamp::now",
        "ZonedDateTime::now",
        "now_v7",
    ];
    let calls: Vec<String> = names.iter().map(|name| format!("{name}(")).collect();

    // Then none is found
    for (path, text) in &files {
        for call in &calls {
            assert!(
                !text.contains(call.as_str()),
                "{} calls {call}",
                path.display()
            );
        }
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn every_rannoch_processor_onnx_test_runs_with_the_clock_frozen() -> Result<()> {
    // Given rannoch-processor-onnx's tests
    let files = sources()?;

    // When they are read for how each one runs
    let mut runs = 0;
    for (path, text) in &files {
        for line in text.lines().map(str::trim) {
            // Then none runs as a plain test, and each tokio test freezes the clock
            assert_ne!(line, "#[test]", "{} has a plain test", path.display());
            if line.starts_with("#[tokio::test") || line.starts_with("#[tokio::main") {
                assert!(
                    line.ends_with("start_paused = true)]"),
                    "{}: {line}",
                    path.display()
                );
                runs += 1;
            }
        }
    }
    // 4 in the library and 9 here
    assert_eq!(runs, 13);
    Ok(())
}
