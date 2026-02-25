
#[derive(Clone, Debug, Default)]
pub struct Signature {
    signature: String
}

impl Signature {
    pub fn new(signature: String) -> Self {
        Signature { signature }
    }

    pub fn content(&self) -> &str {
        &self.signature
    }
}
