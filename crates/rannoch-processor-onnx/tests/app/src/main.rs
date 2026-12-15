//! The app: registers embed and classify over the fixture model2vec model, reads its flow files
//! from `flows` in the folder it runs in, and prints each processor's number and whether the
//! queue runs it.

use rannoch_flow::Wired;
use rannoch_processor::Registry;
use rannoch_queue::Flows;
use serde_json::Value;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut registry = Registry::<u16>::default();
    #[cfg(feature = "onnx")]
    {
        use rannoch_processor_onnx::{Classify, Embed, Model};
        let model = std::path::Path::new("../fixtures/model2vec");
        let tokenizer = std::fs::read_to_string(model.join("tokenizer.json"))?;
        let embed = || Embed::new(Model::open(&model.join("onnx/model.onnx"))?, &tokenizer);
        registry.register("embed", 20, embed()?)?;
        let labels = [("bug", "the app crashed with an error and is broken")];
        registry.register("classify", 30, Classify::new(embed()?, &labels)?)?;
    }
    let tys: Vec<u16> = registry.tys().collect();
    let wired = Wired::<u16, Value>::read(registry)?;
    for ty in tys {
        println!("{ty} {}", wired.flow(ty).is_some());
    }
    Ok(())
}
