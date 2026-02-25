use std::fs;
use std::io::Write;
use crate::DataRepresentation::formats::SIGNATURE;
use crate::DataRepresentation::signature_representation::Signature;

pub trait SignatureFormats {
    fn read(&self, file: &str) -> Signature;
    fn write(&self, file: &str, signature: &Signature);
}


impl SignatureFormats for SIGNATURE {
    fn read(&self, file: &str) -> Signature {
        let content = fs::read_to_string(file)
            .expect("Failed to read signature file");
        Signature::new(content)
    }

    fn write(&self, file: &str, signature: &Signature) {
        let mut file = fs::File::create(file)
            .expect("Failed to create signature file");
        file.write_all(signature.content().as_bytes())
            .expect("Failed to write signature file");
    }
}