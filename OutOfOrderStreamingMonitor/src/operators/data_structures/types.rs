use std::ops::Range;

#[derive(PartialEq, Eq, Debug)]
pub enum CleanUp {
    CleanUp,
    Keep
}

#[derive(Clone, Debug)]
pub enum CompressedUpdateVariant0b {
    Uncompressed(usize, usize),
    Compressed(Range<usize>, usize)
}

#[derive(Clone, Debug)]
pub enum CompressedUpdateVariantab {
    Uncompressed(usize, Range<usize>),
    Compressed(Range<usize>, Range<usize>)
}

impl PartialEq for CompressedUpdateVariantab {
    fn eq(&self, other: &Self) -> bool {
        match self {
            CompressedUpdateVariantab::Uncompressed(tp, range) => {
                match other {
                    CompressedUpdateVariantab::Uncompressed(otp, orange) => otp == tp && range == orange,
                    CompressedUpdateVariantab::Compressed(_, _) => false
                }
            }
            CompressedUpdateVariantab::Compressed(tps, range) => {
                match other {
                    CompressedUpdateVariantab::Uncompressed(_, _) => false,
                    CompressedUpdateVariantab::Compressed(otp, orange) => otp == tps && range == orange
                }
            }
        }
    }

    fn ne(&self, other: &Self) -> bool {
        !self.eq(other)
    }
}