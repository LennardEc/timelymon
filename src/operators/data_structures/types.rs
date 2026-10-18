#[derive(PartialEq, Eq, Debug)]
pub enum CleanUp {
    CleanUp,
    Keep,
}

pub fn combined_verdict(c0: CleanUp, c1: CleanUp) -> CleanUp {
    if let (CleanUp::CleanUp, CleanUp::CleanUp) = (c0, c1) {
        CleanUp::CleanUp
    } else {
        CleanUp::Keep
    }
}

