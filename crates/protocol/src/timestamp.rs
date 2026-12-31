use {
    crate::error::{ProtocolError, TimestampError},
    core::{fmt, str::FromStr},
    serde::{Deserialize, Deserializer, Serialize},
};

/// Minimum representable Unix timestamp in milliseconds (`0000-01-01T00:00:00.000Z`).
const MIN_UNIX_MILLIS: i64 = -62_167_219_200_000;

/// Maximum representable Unix timestamp in milliseconds (`9999-12-31T23:59:59.999Z`).
const MAX_UNIX_MILLIS: i64 = 253_402_300_799_999;

const MILLIS_PER_DAY: i64 = 86_400_000;

/// Canonical millisecond-precision UTC timestamp formatted strictly as `YYYY-MM-DDThh:mm:ss.sssZ`.
///
/// Because the wire representation uses zero-padded big-endian decimal calendar fields with a fixed
/// `Z` UTC suffix, lexicographical ordering (`Ord`) is identical to chronological ordering across
/// `0000-01-01T00:00:00.000Z` through `9999-12-31T23:59:59.999Z`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct UtcTimestamp(String);

impl UtcTimestamp {
    /// Unix epoch constant (`1970-01-01T00:00:00.000Z`).
    pub const UNIX_EPOCH_STR: &'static str = "1970-01-01T00:00:00.000Z";

    pub fn try_new(value: &str) -> Result<Self, ProtocolError> {
        let _ = parse_components(value)?;
        Ok(Self(value.to_owned()))
    }

    /// Formats a signed Unix millisecond offset from `1970-01-01T00:00:00.000Z` as `YYYY-MM-DDThh:mm:ss.sssZ`.
    pub fn from_unix_millis(unix_millis: i64) -> Result<Self, ProtocolError> {
        if !(MIN_UNIX_MILLIS..=MAX_UNIX_MILLIS).contains(&unix_millis) {
            return Err(TimestampError::OutOfRange { unix_millis }.into());
        }

        let days = unix_millis.div_euclid(MILLIS_PER_DAY);
        let day_ms = unix_millis.rem_euclid(MILLIS_PER_DAY) as u64;

        let (year, month, day) = civil_from_days(days);
        let hour = (day_ms / 3_600_000) as u16;
        let minute = ((day_ms % 3_600_000) / 60_000) as u16;
        let second = ((day_ms % 60_000) / 1_000) as u16;
        let millis = (day_ms % 1_000) as u16;

        Ok(Self(format!(
            "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z"
        )))
    }

    /// Converts this UTC timestamp to signed milliseconds relative to `1970-01-01T00:00:00.000Z`.
    pub fn to_unix_millis(&self) -> i64 {
        // Guaranteed valid by every constructor of `UtcTimestamp`.
        let Ok(parts) = parse_components(&self.0) else {
            return 0;
        };
        let days = days_from_civil(
            i64::from(parts.year),
            u32::from(parts.month),
            u32::from(parts.day),
        );
        let day_ms = i64::from(parts.hour) * 3_600_000
            + i64::from(parts.minute) * 60_000
            + i64::from(parts.second) * 1_000
            + i64::from(parts.millis);
        days * MILLIS_PER_DAY + day_ms
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Copy, Debug)]
struct CivilTimeParts {
    year: u16,
    month: u16,
    day: u16,
    hour: u16,
    minute: u16,
    second: u16,
    millis: u16,
}

fn parse_components(value: &str) -> Result<CivilTimeParts, TimestampError> {
    let bytes = value.as_bytes();
    if bytes.len() != 24 {
        return Err(TimestampError::InvalidFormat);
    }
    if bytes[4] != b'-'
        || bytes[7] != b'-'
        || bytes[10] != b'T'
        || bytes[13] != b':'
        || bytes[16] != b':'
        || bytes[19] != b'.'
        || bytes[23] != b'Z'
    {
        return Err(TimestampError::InvalidFormat);
    }

    let year = parse_digits(&bytes[0..4])?;
    let month = parse_digits(&bytes[5..7])?;
    let day = parse_digits(&bytes[8..10])?;
    let hour = parse_digits(&bytes[11..13])?;
    let minute = parse_digits(&bytes[14..16])?;
    let second = parse_digits(&bytes[17..19])?;
    let millis = parse_digits(&bytes[20..23])?;

    if !(1..=12).contains(&month) {
        return Err(TimestampError::InvalidCalendarValue {
            field: "month",
            value: month,
        });
    }
    let max_day = days_in_month(year, month);
    if day < 1 || day > max_day {
        return Err(TimestampError::InvalidCalendarValue {
            field: "day",
            value: day,
        });
    }
    if hour > 23 {
        return Err(TimestampError::InvalidCalendarValue {
            field: "hour",
            value: hour,
        });
    }
    if minute > 59 {
        return Err(TimestampError::InvalidCalendarValue {
            field: "minute",
            value: minute,
        });
    }
    if second > 59 {
        return Err(TimestampError::InvalidCalendarValue {
            field: "second",
            value: second,
        });
    }

    Ok(CivilTimeParts {
        year,
        month,
        day,
        hour,
        minute,
        second,
        millis,
    })
}

fn parse_digits(slice: &[u8]) -> Result<u16, TimestampError> {
    let mut acc: u16 = 0;
    for &byte in slice {
        if !byte.is_ascii_digit() {
            return Err(TimestampError::InvalidFormat);
        }
        acc = acc * 10 + u16::from(byte - b'0');
    }
    Ok(acc)
}

const fn is_leap_year(year: u16) -> bool {
    (year.is_multiple_of(4) && !year.is_multiple_of(100)) || year.is_multiple_of(400)
}

const fn days_in_month(year: u16, month: u16) -> u16 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        },
        _ => 0,
    }
}

/// Howard Hinnant's proleptic Gregorian days-from-civil relative to `1970-01-01`.
const fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = if month <= 2 {
        year - 1
    } else {
        year
    };
    let era = if y >= 0 {
        y
    } else {
        y - 399
    } / 400;
    let yoe = (y - era * 400) as u64;
    let shifted_month = if month > 2 {
        month as u64 - 3
    } else {
        month as u64 + 9
    };
    let doy = (153 * shifted_month + 2) / 5 + day as u64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe as i64 - 719_468
}

/// Howard Hinnant's proleptic Gregorian civil-from-days relative to `1970-01-01`.
const fn civil_from_days(days_since_epoch: i64) -> (u16, u16, u16) {
    let z = days_since_epoch + 719_468;
    let era = if z >= 0 {
        z
    } else {
        z - 146_096
    } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 {
        mp + 3
    } else {
        mp - 9
    };
    let year = if month <= 2 {
        y + 1
    } else {
        y
    };
    (year as u16, month as u16, day as u16)
}

impl AsRef<str> for UtcTimestamp {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl fmt::Display for UtcTimestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for UtcTimestamp {
    type Err = ProtocolError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::try_new(s)
    }
}

impl TryFrom<&str> for UtcTimestamp {
    type Error = ProtocolError;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl TryFrom<String> for UtcTimestamp {
    type Error = ProtocolError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        let _ = parse_components(&value)?;
        Ok(Self(value))
    }
}

impl<'de> Deserialize<'de> for UtcTimestamp {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = String::deserialize(deserializer)?;
        Self::try_from(raw).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_valid_utc_timestamps_and_round_trips_unix_millis() {
        let cases = [
            ("0000-01-01T00:00:00.000Z", MIN_UNIX_MILLIS),
            ("1969-12-31T23:59:59.999Z", -1),
            ("1970-01-01T00:00:00.000Z", 0),
            ("2000-02-29T12:30:45.678Z", 951_827_445_678),
            ("2026-12-30T14:58:07.123Z", 1_798_642_687_123),
            ("9999-12-31T23:59:59.999Z", MAX_UNIX_MILLIS),
        ];

        for (literal, expected_ms) in cases {
            let parsed = UtcTimestamp::try_new(literal);
            assert!(parsed.is_ok(), "expected valid timestamp: {literal}");
            if let Ok(ts) = parsed {
                assert_eq!(ts.to_unix_millis(), expected_ms, "mismatch for {literal}");
                assert_eq!(UtcTimestamp::from_unix_millis(expected_ms), Ok(ts));
            }
        }
    }

    #[test]
    fn lexicographical_order_equals_chronological_order() {
        let earlier = UtcTimestamp::from_unix_millis(1_700_000_000_000);
        let later = UtcTimestamp::from_unix_millis(1_700_000_000_001);
        assert!(earlier.is_ok() && later.is_ok());
        if let (Ok(earlier), Ok(later)) = (earlier, later) {
            assert!(earlier < later);
            assert!(earlier.to_unix_millis() < later.to_unix_millis());
        }
    }

    #[test]
    fn rejects_non_utc_offsets_bad_lengths_and_invalid_calendar_dates() {
        for bad_format in [
            "",
            "2026-12-30",
            "2026-12-30T14:58:07Z",
            "2026-12-30T14:58:07.123456Z",
            "2026-12-30 14:58:07.123Z",
            "2026-12-30T14:58:07.123z",
            "2026-12-30T14:58:07+00:00",
            "2026-12-30T14:58:07.123+02:00",
            "202a-12-30T14:58:07.123Z",
        ] {
            assert_eq!(
                UtcTimestamp::try_new(bad_format),
                Err(ProtocolError::InvalidTimestamp(
                    TimestampError::InvalidFormat
                )),
                "expected InvalidFormat for {bad_format:?}"
            );
        }

        let calendar_errors = [
            ("2026-00-10T00:00:00.000Z", "month", 0),
            ("2026-13-10T00:00:00.000Z", "month", 13),
            ("2026-04-31T00:00:00.000Z", "day", 31),
            ("2026-02-29T00:00:00.000Z", "day", 29),
            ("1900-02-29T00:00:00.000Z", "day", 29),
            ("2026-12-00T00:00:00.000Z", "day", 0),
            ("2026-12-30T24:00:00.000Z", "hour", 24),
            ("2026-12-30T14:60:00.000Z", "minute", 60),
            ("2026-12-30T14:58:60.000Z", "second", 60),
        ];
        for (input, field, value) in calendar_errors {
            assert_eq!(
                UtcTimestamp::try_new(input),
                Err(ProtocolError::InvalidTimestamp(
                    TimestampError::InvalidCalendarValue { field, value }
                )),
                "expected InvalidCalendarValue for {input}"
            );
            let json = format!("\"{input}\"");
            assert!(
                serde_json::from_str::<UtcTimestamp>(&json).is_err(),
                "expected JSON deserialization rejection for {input}"
            );
        }

        assert_eq!(
            UtcTimestamp::from_unix_millis(MIN_UNIX_MILLIS - 1),
            Err(ProtocolError::InvalidTimestamp(
                TimestampError::OutOfRange {
                    unix_millis: MIN_UNIX_MILLIS - 1,
                }
            ))
        );
        assert_eq!(
            UtcTimestamp::from_unix_millis(MAX_UNIX_MILLIS + 1),
            Err(ProtocolError::InvalidTimestamp(
                TimestampError::OutOfRange {
                    unix_millis: MAX_UNIX_MILLIS + 1,
                }
            ))
        );
    }

    proptest::proptest! {
        #[test]
        fn valid_unix_millis_round_trip_and_preserve_lexicographical_ordering(
            a in MIN_UNIX_MILLIS..=MAX_UNIX_MILLIS,
            b in MIN_UNIX_MILLIS..=MAX_UNIX_MILLIS,
        ) {
            let ts_a = UtcTimestamp::from_unix_millis(a)
                .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
            let ts_b = UtcTimestamp::from_unix_millis(b)
                .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;

            proptest::prop_assert_eq!(ts_a.to_unix_millis(), a);
            proptest::prop_assert_eq!(ts_b.to_unix_millis(), b);
            proptest::prop_assert_eq!(UtcTimestamp::try_new(ts_a.as_str()), Ok(ts_a.clone()));
            proptest::prop_assert_eq!(ts_a.cmp(&ts_b), a.cmp(&b));

            let json = serde_json::to_string(&ts_a)
                .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
            let decoded: UtcTimestamp = serde_json::from_str(&json)
                .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
            proptest::prop_assert_eq!(decoded, ts_a);
        }

        #[test]
        fn arbitrary_timestamp_string_matches_json_deserialization(raw in ".*") {
            let json = serde_json::to_string(&raw)
                .map_err(|e| proptest::test_runner::TestCaseError::fail(e.to_string()))?;
            let parsed = UtcTimestamp::try_new(&raw);
            let deserialized: Result<UtcTimestamp, _> = serde_json::from_str(&json);
            proptest::prop_assert_eq!(parsed.is_ok(), deserialized.is_ok());
            if let (Ok(a), Ok(b)) = (parsed, deserialized) {
                proptest::prop_assert_eq!(a, b);
            }
        }
    }
}
