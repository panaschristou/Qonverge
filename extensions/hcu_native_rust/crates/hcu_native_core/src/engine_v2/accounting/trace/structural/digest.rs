use super::{
    trace_record_digest_token, EngineV2Error, TraceRangeDigest, TraceRecord,
    TRACE_AUTHORITY_ROW_SCHEMA, TRACE_DIGEST_ALGORITHM, TRACE_DIGEST_SCHEMA,
};

impl TraceRangeDigest {
    pub fn from_record(record: &TraceRecord, commit: u64) -> Self {
        let token = trace_record_digest_token(record, commit);
        Self {
            row_count: 1,
            ordered: token,
            order_insensitive: token,
        }
    }

    pub fn checked_append(self, suffix: Self) -> Result<Self, EngineV2Error> {
        let row_count = self
            .row_count
            .checked_add(suffix.row_count)
            .ok_or(EngineV2Error::IdentityOverflow("trace digest row"))?;
        Ok(Self {
            row_count,
            ordered: self
                .ordered
                .wrapping_add(suffix.ordered)
                .wrapping_add(u128::from(self.row_count).wrapping_mul(suffix.order_insensitive)),
            order_insensitive: self
                .order_insensitive
                .wrapping_add(suffix.order_insensitive),
        })
    }

    pub const fn row_count(self) -> u64 {
        self.row_count
    }

    pub const fn ordered(self) -> u128 {
        self.ordered
    }

    pub const fn order_insensitive(self) -> u128 {
        self.order_insensitive
    }

    pub fn ordered_hex(self) -> String {
        format!("{:032x}", self.ordered)
    }

    pub fn order_insensitive_hex(self) -> String {
        format!("{:032x}", self.order_insensitive)
    }

    pub fn metadata_value(self) -> serde_json::Value {
        serde_json::json!({
            "schema": TRACE_DIGEST_SCHEMA,
            "algorithm": TRACE_DIGEST_ALGORITHM,
            "row_schema": TRACE_AUTHORITY_ROW_SCHEMA,
            "complete": true,
            "composable": true,
            "row_count": self.row_count,
            "ordered": format!("{:032x}", self.ordered),
            "order_insensitive": format!("{:032x}", self.order_insensitive),
            "legacy_expanded_json_fnv1a64": {
                "complete": false,
                "status": "legacy_algorithm_not_composable",
            },
        })
    }
}
