//! Civil dates for the simulated clock: milliseconds since 2027-01-01T00:00Z.

pub const DAY: i64 = 86_400_000;
const EPOCH: i64 = 20_819; // days from 1970-01-01 to 2027-01-01

/// (year, month, day) of a day number since 1970-01-01 (Hinnant's civil_from_days).
pub fn civil(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + i64::from(m <= 2), m, d)
}

/// The day number since 1970-01-01 of a civil date.
pub fn days(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The clock's ms at 00:00Z of a civil date.
pub fn at(y: i64, m: i64, d: i64) -> i64 {
    (days(y, m, d) - EPOCH) * DAY
}

/// The civil date of the clock's ms.
pub fn date(ms: i64) -> (i64, i64, i64) {
    civil(ms.div_euclid(DAY) + EPOCH)
}

pub fn days_in_month(y: i64, m: i64) -> i64 {
    let (ny, nm) = if m == 12 { (y + 1, 1) } else { (y, m + 1) };
    days(ny, nm, 1) - days(y, m, 1)
}

pub fn show(ms: i64) -> String {
    let (y, m, d) = date(ms);
    format!("{y}-{m:02}-{d:02}")
}
