use sha2::{Digest, Sha256};
use std::{io::Read, path::Path, sync::Arc};
use tokenizers::Tokenizer;

pub const INITIAL_DECISION_TOKENS: usize = 16_384;
pub const EXTENDED_DECISION_TOKENS: usize = 32_768;
pub const DECISION_MODEL_CEILING: usize = 131_072;
const MAX_TOKENIZER_BYTES: u64 = 20 * 1024 * 1024;
const TOKENIZER_SHA256: &str = "623c34567aebb18582765289fbe23d901c62704d6518d71866e0e58db892b5b7";

#[derive(Clone)]
pub struct DecisionTokenizer(Arc<Tokenizer>);

impl DecisionTokenizer {
    pub fn load(path: &Path) -> Result<Self, &'static str> {
        let file = std::fs::File::open(path).map_err(|_| "cannot open Nemotron tokenizer")?;
        if !file.metadata().is_ok_and(|meta| meta.is_file()) {
            return Err("Nemotron tokenizer must be a regular file");
        }
        let mut bytes = Vec::new();
        file.take(MAX_TOKENIZER_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| "cannot read Nemotron tokenizer")?;
        if bytes.len() as u64 > MAX_TOKENIZER_BYTES
            || format!("{:x}", Sha256::digest(&bytes)) != TOKENIZER_SHA256
        {
            return Err("Nemotron tokenizer checksum mismatch");
        }
        Tokenizer::from_bytes(&bytes)
            .map(|tokenizer| Self(Arc::new(tokenizer)))
            .map_err(|_| "invalid Nemotron tokenizer")
    }

    pub fn count(&self, text: &str) -> Result<usize, &'static str> {
        self.0
            .encode_fast(text, false)
            .map(|encoding| encoding.len())
            .map_err(|_| "Nemotron tokenization failed")
    }

    #[cfg(test)]
    pub(in crate::inference) fn fixture() -> Self {
        let model = tokenizers::models::wordlevel::WordLevel::builder()
            .vocab([("[UNK]".into(), 0)].into_iter().collect())
            .unk_token("[UNK]".into())
            .build()
            .unwrap();
        let mut tokenizer = Tokenizer::new(model);
        tokenizer.with_pre_tokenizer(Some(tokenizers::pre_tokenizers::whitespace::Whitespace));
        Self(Arc::new(tokenizer))
    }
}
