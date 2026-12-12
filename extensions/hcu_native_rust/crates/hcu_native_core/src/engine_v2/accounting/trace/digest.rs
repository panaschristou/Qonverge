use super::{RouteLinkId, TraceRecord, FNV_OFFSET, FNV_PRIME};

pub(super) fn fnv1a64(bytes: &[u8]) -> u64 {
    fnv1a64_update(FNV_OFFSET, bytes)
}

pub(super) fn fnv1a64_update(mut hash: u64, bytes: &[u8]) -> u64 {
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

pub(super) fn trace_record_digest_token(record: &TraceRecord, commit: u64) -> u128 {
    let mut token = 0x4859_4252_4944_5143_5452_4143_455f_5631_u128;
    trace_digest_field(&mut token, 1, u128::from(commit));
    trace_digest_field(&mut token, 2, trace_digest_bytes(record.source.as_bytes()));
    trace_digest_field(
        &mut token,
        3,
        trace_digest_bytes(record.stage_signature.as_bytes()),
    );
    trace_digest_field(&mut token, 4, u128::from(record.allocation.0));
    trace_digest_field(&mut token, 5, u128::from(record.instance.0));
    trace_digest_field(&mut token, 6, record.job.0 as u128);
    trace_digest_field(&mut token, 7, u128::from(record.task_index.is_some()));
    trace_digest_field(
        &mut token,
        8,
        record.task_index.map(u128::from).unwrap_or_default(),
    );
    trace_digest_field(&mut token, 9, u128::from(record.resource.0));
    trace_digest_field(
        &mut token,
        10,
        trace_digest_bytes(record.resource_label.as_bytes()),
    );
    trace_digest_field(&mut token, 11, trace_digest_bytes(record.stage.as_bytes()));
    trace_digest_field(&mut token, 12, u128::from(record.batch.is_some()));
    trace_digest_field(
        &mut token,
        13,
        record
            .batch
            .as_deref()
            .map(str::as_bytes)
            .map(trace_digest_bytes)
            .unwrap_or_default(),
    );
    trace_digest_field(&mut token, 14, u128::from(record.sequence.0));
    trace_digest_field(&mut token, 15, record.enqueued_at.raw() as u128);
    trace_digest_field(&mut token, 16, record.started_at.raw() as u128);
    trace_digest_field(&mut token, 17, record.completed_at.raw() as u128);
    trace_digest_field(&mut token, 18, u128::from(record.lane.is_some()));
    trace_digest_field(
        &mut token,
        19,
        record
            .lane
            .map(|lane| u128::from(lane.0))
            .unwrap_or_default(),
    );
    trace_digest_field(&mut token, 20, trace_digest_route(&record.route_path));
    trace_digest_field(&mut token, 21, record.capacity_units);
    trace_digest_field(&mut token, 22, record.queue_area_ticks as u128);
    trace_digest_field(&mut token, 23, record.capacity_scale);
    token
}

fn trace_digest_field(token: &mut u128, field: u64, value: u128) {
    *token = token.wrapping_add(trace_digest_coefficient(field).wrapping_mul(value));
}

pub(super) fn trace_digest_coefficient(field: u64) -> u128 {
    let low = splitmix64(field ^ 0x243f_6a88_85a3_08d3);
    let high = splitmix64(field ^ 0x1319_8a2e_0370_7344);
    ((u128::from(high) << 64) | u128::from(low)) | 1
}

fn trace_digest_bytes(bytes: &[u8]) -> u128 {
    let low = fnv1a64(bytes);
    let length = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    let high = splitmix64(low ^ length.rotate_left(17));
    (u128::from(high) << 64) | u128::from(low)
}

fn trace_digest_route(route: &[RouteLinkId]) -> u128 {
    let mut low = FNV_OFFSET;
    low = fnv1a64_update(
        low,
        &u64::try_from(route.len()).unwrap_or(u64::MAX).to_le_bytes(),
    );
    for link in route {
        low = fnv1a64_update(low, &link.0.to_le_bytes());
    }
    let high = splitmix64(low ^ 0xa409_3822_299f_31d0);
    (u128::from(high) << 64) | u128::from(low)
}

fn splitmix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

pub(super) fn wrapping_sum_first_n(n: u64) -> u128 {
    if n == 0 {
        return 0;
    }
    let mut left = u128::from(n);
    let mut right = u128::from(n - 1);
    if left % 2 == 0 {
        left /= 2;
    } else {
        right /= 2;
    }
    left.wrapping_mul(right)
}

pub(super) fn wrapping_sum_squares_first_n(n: u64) -> u128 {
    if n == 0 {
        return 0;
    }
    let mut factors = [u128::from(n), u128::from(n - 1), u128::from(n) * 2 - 1];
    if factors[0] % 2 == 0 {
        factors[0] /= 2;
    } else {
        factors[1] /= 2;
    }
    let divisible_by_three = factors
        .iter()
        .position(|factor| factor % 3 == 0)
        .expect("one consecutive-square-sum factor is divisible by three");
    factors[divisible_by_three] /= 3;
    factors
        .into_iter()
        .fold(1_u128, |product, factor| product.wrapping_mul(factor))
}
