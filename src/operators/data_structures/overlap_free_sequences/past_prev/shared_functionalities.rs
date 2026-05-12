use crate::operators::data_structures::overlap_free_sequences::types::PrevSatA;
pub fn find_neighbours_a_b(v: &Vec<PrevSatA>, tp: usize) -> (Option<usize>, Option<usize>) {
    if v.len() == 1 {
        // only one element decide if its the pred or succ of tp
        if v[0].tp > tp {
            (None, Some(0))
        } else {
            (Some(0), None)
        }
    } else {
        let index = find_index_sata(v, tp);
        if index.is_none() {
            (Some(v.len() - 1), None)
        } else {
            let ind = index.unwrap();
            if ind == 0 {
                (None, Some(ind))
            } else if ind == v.len() {
                (Some(ind - 1), None)
            } else {
                (Some(ind - 1), Some(ind))
            }
        }
    }
}

fn find_index_sata(tmp: &Vec<PrevSatA>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        if mid < 0 {
            return None;
        }

        let comp = compare_sata(&tmp[mid as usize], k);

        if comp == 0 {
            return Some(mid as usize);
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return Some((end + 1) as usize);
}

fn compare_sata(tup: &PrevSatA, time_point: usize) -> i8 {
    let tup_tp = tup.tp;
    if time_point > tup_tp {
        1
    } else if time_point < tup_tp {
        -1
    } else {
        0
    }
}
