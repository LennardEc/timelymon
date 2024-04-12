use parser::formula_syntax_tree::{Arg, Constant};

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

pub fn get_wanted_indices(all: &Vec<String>, unwanted: &Vec<String>, ) -> (Vec<usize>, Vec<String>) {
    let mut indices = if all.len() > unwanted.len() {
        Vec::with_capacity(all.len()-unwanted.len())
    } else {
        Vec::new()
    };

    all.iter().enumerate().for_each(|(i, x)| {
        if !unwanted.contains(x) {
            indices.push(i);
        }
    });

    let mut attrs = all.clone();
    attrs.retain(|x| !unwanted.contains(&x));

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

pub fn find_common_bound_variables(fst: Vec<String>, snd: Vec<String>, ) -> (Vec<String>, Vec<usize>, Vec<usize>) {
    let mut new_var_name_order = Vec::new();
    let mut lhs_key_indices = Vec::new();
    let mut rhs_key_indices = Vec::new();

    fst.clone().into_iter().enumerate()
        .for_each(|(i, var_name)| {
            snd.clone().into_iter().enumerate()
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

pub fn find_common_bound_variables1(fst: Vec<String>, snd: Vec<String>) -> (Vec<String>, Vec<usize>, Vec<usize>) {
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
                        lhs_key_indices.push(i);
                        rhs_key_indices.push(j);
                    }
                })
        });

    let mut keys = Vec::new();
    let mut non_keys_rhs = vec![];

    let mut non_keys_lhs: Vec<String> = vec![];
    for (i, &ref key) in fst.clone().iter().enumerate() {
        if !lhs_key_indices.contains(&i) {
            non_keys_lhs.push(key.clone())
        }
        else {
            keys.push(key.clone())
        }
    }

    for (i, &ref key) in snd.clone().iter().enumerate() {
        if !rhs_key_indices.contains(&i) {
            non_keys_rhs.push(key.clone())
        }
    }

    let mut tmp_order = non_keys_lhs.clone();
    tmp_order.append(&mut keys);
    tmp_order.append(&mut non_keys_rhs);

    (tmp_order, lhs_key_indices, rhs_key_indices)
}

pub fn restore_original_order(
    tuple: Vec<Arg>,
    fst: Vec<String>,
    snd: Vec<String>,
    new_var_order: Vec<String>,
) -> Vec<Arg> {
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

    let mut tmp_snd = snd.clone();
    for t in rhs_key_indices.clone() {
        tmp_snd.remove(t);
    }
    let mut ordered_vec = fst.clone();
    ordered_vec.append(&mut tmp_snd);

    let mut pos: Vec<usize> = Vec::new();
    // find variable position from original in new_var_order
    for v in ordered_vec.clone() {
        new_var_order.iter().enumerate().for_each(|(ind, name)| {
            if v == *name {
                pos.push(ind.clone());
            }
        });
    }

    let mut vec_new_tup = Vec::new();
    let mut new_names = Vec::new();
    for ind in pos.clone() {
        vec_new_tup.push(tuple[ind].clone());
        new_names.push(new_var_order[ind].clone());
    }

    println!("Reordered in operator:");
    for x in new_names.clone() {
        print!(" {} ", x);
    }
    println!();

    return vec_new_tup;
}
