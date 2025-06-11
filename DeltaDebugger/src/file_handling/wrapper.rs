use std::fmt::Display;
use dialoguer::{Select};

pub fn select_option<T: ToString>(prompt: &str, options: &[T]) -> usize {
    Select::new().with_prompt(prompt).items(&options).interact().unwrap()
}

pub fn select_bool_option<T: ToString>(prompt: &str, options: &[T]) -> bool {
    Select::new().with_prompt(prompt).items(&options).interact().unwrap() == 0usize
}