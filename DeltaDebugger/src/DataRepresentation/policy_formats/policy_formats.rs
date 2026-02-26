use crate::DataRepresentation::formats::MFOTL;
use crate::DataRepresentation::policy_representation::Policy;

pub trait PolicyFormats {
    fn read(&self, file: &str) -> Policy;
    fn write(&self, file: &str, policy: &Policy);
}



impl PolicyFormats for MFOTL {
    fn read(&self, file: &str) -> Policy {
        todo!()
    }

    fn write(&self, file: &str, policy: &Policy) {
        todo!()
    }
}