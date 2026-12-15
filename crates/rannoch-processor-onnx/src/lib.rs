#![warn(missing_docs)]
//! Processors that run a local ONNX model: a numeric model, a text embedding and a text
//! classifier. Every model runs through ort, or through tract when the `tract` feature is on.
//!
//! The app opens each model file with [`Model::open`] and makes its processors: [`Infer`] for a
//! numeric model, [`Embed`] for a model2vec embedding model, and [`Classify`] over an `Embed` and
//! the app's labels. It registers each as it does any processor, under a name and a number.
//!
//! # Example
//!
//! The model here is the crate's test model, `tests/models/add.onnx`, which adds its inputs `a`
//! and `b` and gives the sum as `y`; an app opens its own file.
//!
//! ```
//! use std::path::Path;
//!
//! use rannoch_processor::Registry;
//! use rannoch_processor_onnx::{Infer, Model};
//! use serde_json::json;
//! use uuid::Uuid;
//!
//! let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/models/add.onnx");
//! let mut registry = Registry::<u16>::default();
//! registry.register("add", 10, Infer::new(Model::open(Path::new(path))?))?;
//!
//! let sum = registry.up(10, r#"{"a": 2.5, "b": 4.0}"#, Uuid::nil());
//! assert_eq!(sum, Ok(json!({ "y": 6.5 })));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! `Embed` and `Classify` need a model2vec model and its `tokenizer.json`. This example reads the
//! `onnx/model.onnx` and `tokenizer.json` of minishlab/potion-base-8M from a local directory the
//! repo does not hold, so it is not run; the crate's scenarios use the small fixture model of
//! `tests/fixtures/model2vec`, laid out the same way.
//!
//! ```no_run
//! use std::path::Path;
//!
//! use rannoch_processor::Registry;
//! use rannoch_processor_onnx::{Classify, Embed, Model};
//!
//! let dir = Path::new("potion-base-8M");
//! let tokenizer = std::fs::read_to_string(dir.join("tokenizer.json"))?;
//! let embed = || -> Result<Embed, Box<dyn std::error::Error>> {
//!     Ok(Embed::new(Model::open(&dir.join("onnx/model.onnx"))?, &tokenizer)?)
//! };
//!
//! let labels = [
//!     ("bug", "the app crashed with an error and is broken"),
//!     ("question", "how do I do this, can you explain"),
//! ];
//! let mut registry = Registry::<u16>::default();
//! registry.register("embed", 20, embed()?)?;
//! registry.register("classify", 30, Classify::new(embed()?, &labels)?)?;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use rannoch_processor::Processor;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

/// One one-dimensional input tensor.
enum Input {
    F32(Vec<f32>),
    I64(Vec<i64>),
}

/// The outputs of one run, by name, each flattened.
type Outputs = Vec<(String, Vec<f32>)>;

/// A loaded ONNX model file, run through ort, or through tract with the `tract` feature.
#[derive(Debug)]
pub struct Model {
    #[cfg(not(feature = "tract"))]
    session: std::sync::Mutex<ort::session::Session>,
    #[cfg(feature = "tract")]
    plan: tract_onnx::prelude::TypedRunnableModel<tract_onnx::prelude::TypedModel>,
    inputs: Vec<String>,
}

impl Model {
    /// Loads the model file at `path` into an ort session.
    /// # Errors
    /// The runtime's error, when the file does not load as a model.
    #[cfg(not(feature = "tract"))]
    pub fn open(path: &Path) -> Result<Self, String> {
        let builder = ort::session::Session::builder();
        let session = builder
            .and_then(|b| b.commit_from_file(path))
            .map_err(err)?;
        let inputs = session.inputs.iter().map(|i| i.name.clone()).collect();
        let session = std::sync::Mutex::new(session);
        Ok(Self { session, inputs })
    }

    /// Loads the model file at `path` and optimizes it into a tract plan.
    /// # Errors
    /// The runtime's error, when the file does not load as a model.
    #[cfg(feature = "tract")]
    pub fn open(path: &Path) -> Result<Self, String> {
        use tract_onnx::prelude::*;
        let model = tract_onnx::onnx().model_for_path(path);
        let plan = model
            .and_then(InferenceModel::into_optimized)
            .and_then(TypedModel::into_runnable)
            .map_err(|e| format!("{e:?}"))?;
        let outlets = plan.model().input_outlets().map_err(|e| format!("{e:?}"))?;
        let node = |o: &OutletId| plan.model().node(o.node).name.clone();
        let inputs = outlets.iter().map(node).collect();
        Ok(Self { plan, inputs })
    }

    #[cfg(not(feature = "tract"))]
    fn run(&self, inputs: Vec<(String, Input)>) -> Result<Outputs, String> {
        use ort::value::Tensor;
        let tensor = |input| match input {
            Input::F32(v) => Tensor::from_array(([v.len()], v)).map(Tensor::into_dyn),
            Input::I64(v) => Tensor::from_array(([v.len()], v)).map(Tensor::into_dyn),
        };
        let values = inputs.into_iter().map(|(n, i)| tensor(i).map(|t| (n, t)));
        let values = values.collect::<ort::Result<Vec<_>>>().map_err(err)?;
        let mut session = self.session.lock().map_err(err)?;
        let outputs = session.run(values).map_err(err)?;
        let flat = |(name, value): (&str, ort::value::ValueRef<'_>)| {
            let (_, v) = value.try_extract_tensor::<f32>()?;
            Ok((name.to_owned(), v.to_vec()))
        };
        outputs
            .iter()
            .map(flat)
            .collect::<ort::Result<_>>()
            .map_err(err)
    }

    #[cfg(feature = "tract")]
    fn run(&self, inputs: Vec<(String, Input)>) -> Result<Outputs, String> {
        use tract_onnx::prelude::*;
        let model = self.plan.model();
        let mut by_name: HashMap<String, Input> = inputs.into_iter().collect();
        let mut values = TVec::new();
        for name in &self.inputs {
            let tensor = match by_name.remove(name).ok_or(format!("no input {name}"))? {
                Input::F32(v) => tract_ndarray::Array1::from(v).into_tensor(),
                Input::I64(v) => tract_ndarray::Array1::from(v).into_tensor(),
            };
            values.push(tensor.into());
        }
        let run = || -> TractResult<Outputs> {
            let outputs = self.plan.run(values)?;
            let outlets = model.output_outlets()?;
            let flat = |(outlet, value): (&OutletId, &TValue)| -> TractResult<_> {
                let label = model.outlet_label(*outlet);
                let name = label.unwrap_or(&model.node(outlet.node).name).to_owned();
                let v = value.to_array_view::<f32>()?.iter().copied().collect();
                Ok((name, v))
            };
            outlets.iter().zip(outputs.iter()).map(flat).collect()
        };
        run().map_err(|e| format!("{e:?}"))
    }
}

/// A numeric model as a processor: each field of its input, a number, goes in as a one-element
/// f32 tensor of the same name, and each output of the model gives a field of the same name, the
/// output's first element. The model's own runtime refuses an input it does not take, or one it
/// takes and is not given; a run fails with `the model's output <name> is empty` when an output
/// has no element.
#[derive(Debug)]
pub struct Infer {
    model: Model,
}

impl Infer {
    /// The processor running `model`.
    #[must_use]
    pub fn new(model: Model) -> Self {
        Self { model }
    }
}

impl Processor for Infer {
    type Input = BTreeMap<String, f64>;
    type Output = BTreeMap<String, f64>;

    fn up(&self, input: Self::Input, _step: Uuid) -> Result<Self::Output, String> {
        #[expect(clippy::cast_possible_truncation, reason = "the model's input is f32")]
        let tensor = |(name, x): (String, f64)| (name, Input::F32(vec![x as f32]));
        let outputs = self.model.run(input.into_iter().map(tensor).collect())?;
        let first = |(name, v): (String, Vec<f32>)| {
            let x = v
                .first()
                .ok_or(format!("the model's output {name} is empty"))?;
            Ok((name, f64::from(*x)))
        };
        outputs.into_iter().map(first).collect()
    }

    /// Running a model writes nothing, so there is nothing to take back.
    fn down(&self, _input: Self::Input, _step: Uuid) -> Result<(), String> {
        Ok(())
    }
}

/// What [`Embed`] and [`Classify`] are given.
#[derive(Debug, Serialize, Deserialize)]
pub struct Text {
    /// The text.
    pub text: String,
}

/// What [`Embed`] gives.
#[derive(Debug, Serialize, Deserialize)]
pub struct Vector {
    /// The text's embedding.
    pub vector: Vec<f64>,
}

/// What [`Classify`] gives.
#[derive(Debug, Serialize, Deserialize)]
pub struct Label {
    /// The label nearest the text.
    pub label: String,
}

/// Given [`Text`], gives [`Vector`]: the model2vec embedding, L2-normalized. The text is
/// lowercased and split into words at whitespace, each ASCII punctuation mark a word of its own;
/// each word is cut into the word pieces of the tokenizer's vocabulary, and a word the pieces do
/// not cover whole is dropped. The ids go in as `input_ids`, with `offsets` `[0]` when the model
/// takes it. A run fails with `no word of the text is in the vocabulary` when no word of it gives
/// an id.
#[derive(Debug)]
pub struct Embed {
    model: Model,
    vocab: HashMap<String, i64>,
}

impl Embed {
    /// The processor running `model` with the vocabulary of `tokenizer_json`, the model's
    /// `tokenizer.json`.
    /// # Errors
    /// When `tokenizer_json` does not parse or holds no `model.vocab`.
    pub fn new(model: Model, tokenizer_json: &str) -> Result<Self, String> {
        let tokenizer: Value = serde_json::from_str(tokenizer_json).map_err(err)?;
        let vocab = tokenizer["model"]["vocab"].as_object();
        let vocab = vocab.ok_or("tokenizer.json holds no model.vocab")?;
        let id = |(k, v): (&String, &Value)| Some((k.clone(), v.as_i64()?));
        let vocab = vocab.iter().filter_map(id).collect();
        Ok(Self { model, vocab })
    }

    /// The embedding of `text`: `input_ids`, and `offsets` [0] when the model declares it; `no
    /// word of the text is in the vocabulary` when it gives no ids.
    fn embed(&self, text: &str) -> Result<Vec<f64>, String> {
        let ids = tokenize(&self.vocab, text);
        if ids.is_empty() {
            return Err("no word of the text is in the vocabulary".to_owned());
        }
        let mut inputs = vec![("input_ids".to_owned(), Input::I64(ids))];
        if self.model.inputs.iter().any(|i| i == "offsets") {
            inputs.push(("offsets".to_owned(), Input::I64(vec![0])));
        }
        let outputs = self.model.run(inputs)?;
        let first = outputs.into_iter().next();
        Ok(normalize(&first.ok_or("the model gives no output")?.1))
    }
}

impl Processor for Embed {
    type Input = Text;
    type Output = Vector;

    fn up(&self, input: Text, _step: Uuid) -> Result<Vector, String> {
        let vector = self.embed(&input.text)?;
        Ok(Vector { vector })
    }

    /// Embedding writes nothing, so there is nothing to take back.
    fn down(&self, _input: Text, _step: Uuid) -> Result<(), String> {
        Ok(())
    }
}

/// Given [`Text`], gives [`Label`]: the label whose description's embedding is nearest by
/// cosine. A run fails as `Embed`'s does, with `classify has no labels` when it has none, and
/// with `a zero vector has no nearest label` when the text's embedding or a label's is zero.
#[derive(Debug)]
pub struct Classify {
    embed: Embed,
    labels: Vec<(String, Vec<f64>)>,
}

impl Classify {
    /// The processor choosing among `labels`, each a label and its description; `embed` embeds
    /// each description once, here, and each text the processor is given.
    /// # Errors
    /// The failure to embed a label's description.
    pub fn new(embed: Embed, labels: &[(&str, &str)]) -> Result<Self, String> {
        let label = |(label, about): &(&str, &str)| Ok(((*label).to_owned(), embed.embed(about)?));
        let labels = labels.iter().map(label).collect::<Result<_, String>>()?;
        Ok(Self { embed, labels })
    }
}

impl Processor for Classify {
    type Input = Text;
    type Output = Label;

    fn up(&self, input: Text, _step: Uuid) -> Result<Label, String> {
        let vector = self.embed.embed(&input.text)?;
        let label = nearest(&vector, &self.labels)?.to_owned();
        Ok(Label { label })
    }

    /// Classifying writes nothing, so there is nothing to take back.
    fn down(&self, _input: Text, _step: Uuid) -> Result<(), String> {
        Ok(())
    }
}

#[expect(clippy::needless_pass_by_value, reason = "the shape map_err passes")]
fn err(e: impl ToString) -> String {
    e.to_string()
}

/// The label whose vector is nearest `v` by cosine; `a zero vector has no nearest label` when a
/// cosine is NaN, and `classify has no labels` when there are none.
fn nearest<'a>(v: &[f64], labels: &'a [(String, Vec<f64>)]) -> Result<&'a str, String> {
    let norm = |x: &[f64]| x.iter().map(|a| a * a).sum::<f64>().sqrt();
    let cos = |l: &[f64]| v.iter().zip(l).map(|(a, b)| a * b).sum::<f64>() / (norm(v) * norm(l));
    let cosines: Vec<(&str, f64)> = labels.iter().map(|(l, x)| (l.as_str(), cos(x))).collect();
    if cosines.iter().any(|c| c.1.is_nan()) {
        return Err("a zero vector has no nearest label".to_owned());
    }
    let best = cosines.into_iter().max_by(|a, b| a.1.total_cmp(&b.1));
    best.map(|(label, _)| label)
        .ok_or_else(|| "classify has no labels".to_owned())
}

fn normalize(v: &[f32]) -> Vec<f64> {
    let n = v.iter().map(|x| f64::from(*x).powi(2)).sum::<f64>();
    let n = n.sqrt().max(1e-12);
    v.iter().map(|x| f64::from(*x) / n).collect()
}

/// Lowercase, split on whitespace and punctuation, word pieces over `vocab`, unknowns dropped,
/// no special tokens, as model2vec feeds its static model.
fn tokenize(vocab: &HashMap<String, i64>, text: &str) -> Vec<i64> {
    let mut words = vec![String::new()];
    for ch in text.to_lowercase().chars() {
        if ch.is_ascii_punctuation() {
            words.extend([ch.to_string(), String::new()]);
        } else if ch.is_whitespace() {
            words.push(String::new());
        } else if let Some(word) = words.last_mut() {
            word.push(ch);
        }
    }
    let mut ids = Vec::new();
    for word in words {
        let chars: Vec<char> = word.chars().collect();
        let (mut start, mut pieces) = (0, Vec::new());
        while start < chars.len() {
            let piece = (start + 1..=chars.len()).rev().find_map(|end| {
                let s: String = chars[start..end].iter().collect();
                let s = if start > 0 { format!("##{s}") } else { s };
                vocab.get(&s).map(|id| (*id, end))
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

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};
    use std::path::Path;

    use rannoch_processor::Processor;
    use uuid::Uuid;

    use super::{Infer, Model, nearest, tokenize};

    #[tokio::test(start_paused = true)]
    async fn tokenize_splits_punctuation_and_word_pieces_and_drops_unknowns() {
        let vocab = [
            ("the", 1),
            ("app", 2),
            ("crash", 3),
            ("##es", 4),
            (",", 5),
            ("ok", 6),
        ];
        let vocab: HashMap<String, i64> = vocab.iter().map(|(k, v)| ((*k).into(), *v)).collect();
        assert_eq!(
            tokenize(&vocab, "The app crashes, ok? zzz"),
            [1, 2, 3, 4, 5, 6]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn nearest_picks_the_label_nearest_by_cosine() {
        let labels = [("bug", vec![3.0, 0.0]), ("question", vec![0.0, 1.0])];
        let labels: Vec<(String, Vec<f64>)> =
            labels.into_iter().map(|(l, v)| (l.into(), v)).collect();
        assert_eq!(nearest(&[10.0, 1.0], &labels), Ok("bug"));
        assert_eq!(nearest(&[1.0, 1.2], &labels), Ok("question"));
    }

    #[tokio::test(start_paused = true)]
    async fn nearest_fails_on_a_zero_vector() {
        let labels = [("bug".to_owned(), vec![3.0, 0.0])];
        let zero = Err("a zero vector has no nearest label".to_owned());
        assert_eq!(nearest(&[0.0, 0.0], &labels), zero);
    }

    #[tokio::test(start_paused = true)]
    async fn infer_on_add_gives_the_sum() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/models/add.onnx");
        let add = Infer::new(Model::open(&path).unwrap());
        let out = add.up(
            BTreeMap::from([("a".into(), 2.5), ("b".into(), 4.0)]),
            Uuid::nil(),
        );
        assert_eq!(out, Ok(BTreeMap::from([("y".into(), 6.5)])));
    }
}
