use crate::parser::formula_syntax_tree::Constant;

pub fn split_keys<T: Clone>(vec: Vec<T>, key_indices: &Vec<usize>) -> (Vec<T>, Vec<T>) {
    let mut keys = Vec::with_capacity(vec.len());
    let mut non_keys = Vec::with_capacity(vec.len());

    key_indices.iter().for_each(|i| {
        if let Some(elem) = vec.get(*i) {
            keys.push(elem.clone());
        }
    });
    vec.into_iter().enumerate().for_each(|(i, elem)| {
        if !key_indices.contains(&i) {
            non_keys.push(elem);
        }
    });

    (keys, non_keys)
}

pub fn split_keys_ref<T: Clone>(vec: &Vec<T>, key_indices: &Vec<usize>) -> Vec<T> {
    let mut keys = Vec::with_capacity(key_indices.len());

    key_indices.iter().for_each(|i| {
        if let Some(elem) = vec.get(*i) {
            keys.push((*elem).clone());
        }
    });

    keys
}

pub fn get_wanted_indices<A: AsRef<[String]>, B: AsRef<[String]>>(
    all: A,
    unwanted: B,
) -> (Vec<usize>, Vec<String>) {
    let all_slice = all.as_ref();
    let unwanted_slice = unwanted.as_ref();

    let mut indices = if all_slice.len() > unwanted_slice.len() {
        Vec::with_capacity(all_slice.len() - unwanted_slice.len())
    } else {
        Vec::new()
    };

    all_slice.iter().enumerate().for_each(|(i, x)| {
        if !unwanted_slice.contains(x) {
            indices.push(i);
        }
    });

    let mut attrs: Vec<String> = all_slice.iter().cloned().collect();
    attrs.retain(|x| !unwanted_slice.contains(x));

    (indices, attrs)
}

pub fn get_common_variables(lhs: Vec<String>, rhs: Vec<String>) -> (Vec<String>, Vec<usize>) {
    let mut common = Vec::new();
    let mut index = Vec::new();
    lhs.clone()
        .into_iter()
        .enumerate()
        .for_each(|(_i, var_name)| {
            rhs.clone()
                .into_iter()
                .enumerate()
                .for_each(|(j, var_name2)| {
                    if var_name == var_name2 {
                        common.push(var_name.clone());
                        index.push(j);
                    }
                })
        });
    (common, index)
}

pub fn split_keys_values(vec: Vec<Constant>, key_indices: Vec<usize>) -> Vec<Constant> {
    let mut keys = Vec::with_capacity(key_indices.len());
    key_indices.iter().for_each(|i| {
        if let Some(elem) = vec.get(*i) {
            keys.push((*elem).clone());
        }
    });

    keys
}

pub fn find_common_bound_variables(
    fst: Vec<String>,
    snd: Vec<String>,
) -> (Vec<String>, Vec<usize>, Vec<usize>) {
    let mut new_var_name_order = Vec::new();
    let mut lhs_key_indices = Vec::new();
    let mut rhs_key_indices = Vec::new();

    fst.clone()
        .into_iter()
        .enumerate()
        .for_each(|(i, var_name)| {
            snd.clone()
                .into_iter()
                .enumerate()
                .for_each(|(j, var_name2)| {
                    if var_name == var_name2 {
                        // First columns will be the common ones
                        new_var_name_order.push(var_name2);
                        lhs_key_indices.push(i);
                        rhs_key_indices.push(j);
                    }
                })
        });
    // After the common columns will be the non key columns from the first stream
    transfer_non_key_attrs_to(&mut new_var_name_order, fst, &lhs_key_indices);
    // Finally we add the non key columns from the second stream
    transfer_non_key_attrs_to(&mut new_var_name_order, snd, &rhs_key_indices);

    (new_var_name_order, lhs_key_indices, rhs_key_indices)
}

fn transfer_non_key_attrs_to(attrs: &mut Vec<String>, vec: Vec<String>, key_indices: &Vec<usize>) {
    let (_keys, mut non_keys) = split_keys(vec, key_indices);
    attrs.append(&mut non_keys);
}
