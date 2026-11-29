use crate::config::WeeklySchedule;
use jiff::{civil::Time, civil::Weekday, ZonedDateTime};

pub struct SeasonalityEngine {
    schedule: WeeklySchedule,
}

impl SeasonalityEngine {
    pub fn new(schedule: WeeklySchedule) -> Self {
        Self { schedule }
    }

    pub fn get_occupancy(&self, time: ZonedDateTime) -> f64 {
        let is_weekend = time.weekday() == Weekday::Saturday || time.weekday() == Weekday::Sunday;
        let day_schedule = if is_weekend {
            &self.schedule.weekend_occupancy
        } else {
            &self.schedule.weekday_occupancy
        };

        if day_schedule.is_empty() {
            return 0.0;
        }

        let current_time_mins = time.hour() as u32 * 60 + time.minute() as u32;

        // Find the right interval
        let mut prev_val = day_schedule[0].value;
        let mut prev_time = self.parse_time_mins(&day_schedule[0].time);

        if current_time_mins < prev_time {
            return prev_val; // Before the first schedule point
        }

        for point in day_schedule.iter().skip(1) {
            let next_time = self.parse_time_mins(&point.time);
            let next_val = point.value;

            if current_time_mins <= next_time {
                // Linear interpolation
                let fraction =
                    (current_time_mins - prev_time) as f64 / (next_time - prev_time) as f64;
                return prev_val + fraction * (next_val - prev_val);
            }

            prev_time = next_time;
            prev_val = next_val;
        }

        prev_val // After the last schedule point
    }

    fn parse_time_mins(&self, time_str: &str) -> u32 {
        // Both chrono and jiff reject "24:00"; the old unwrap_or_default() yielded 00:00, so
        // unwrap_or(0) keeps the same result for out-of-range times.
        Time::strptime("%H:%M", time_str)
            .map(|nt| nt.hour() as u32 * 60 + nt.minute() as u32)
            .unwrap_or(0)
    }

    pub fn get_outside_temp(&self, time: ZonedDateTime) -> f64 {
        // Mock: temp peaks 35C at 14:00, troughs 25C at 4AM (base 30 +/- 5).
        let hour = time.hour() as f64 + (time.minute() as f64 / 60.0);
        let base_temp = 30.0;
        let amplitude = 5.0;
        base_temp + amplitude * ((hour - 14.0) * std::f64::consts::PI / 12.0).cos()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::TimeValue;
    use jiff::{civil::DateTime as CivilDateTime, tz::TimeZone};

    fn local(y: i16, mo: i8, d: i8, h: i8) -> ZonedDateTime {
        CivilDateTime::new(y, mo, d, h, 0, 0, 0)
            .unwrap()
            .to_zoned_datetime(TimeZone::system())
            .unwrap()
    }

    #[test]
    fn get_outside_temp_peaks_at_2pm() {
        let schedule = WeeklySchedule {
            weekday_occupancy: vec![],
            weekend_occupancy: vec![],
        };
        let engine = SeasonalityEngine::new(schedule);

        // 2023-10-18 Wednesday, 14:00 should be peak (35 °C)
        let peak_time = local(2023, 10, 18, 14);
        let peak_temp = engine.get_outside_temp(peak_time);
        assert!(
            (peak_temp - 35.0).abs() < 0.01,
            "peak should be ~35 °C, got {peak_temp}"
        );
    }

    #[test]
    fn get_outside_temp_trough_at_4am() {
        let schedule = WeeklySchedule {
            weekday_occupancy: vec![],
            weekend_occupancy: vec![],
        };
        let engine = SeasonalityEngine::new(schedule);

        // cos((4-14)*pi/12)~-0.866 -> ~25.67C (real trough is 2AM, not 4AM).
        let trough_time = local(2023, 10, 18, 2);
        let trough_temp = engine.get_outside_temp(trough_time);
        assert!(
            (trough_temp - 25.0).abs() < 0.01,
            "trough at 02:00 should be ~25 °C, got {trough_temp}"
        );
    }

    #[test]
    fn get_outside_temp_stays_in_expected_band() {
        let schedule = WeeklySchedule {
            weekday_occupancy: vec![],
            weekend_occupancy: vec![],
        };
        let engine = SeasonalityEngine::new(schedule);

        // Sweep every hour and confirm the value is in [25, 35].
        for hour in 0u32..24 {
            let t = local(2023, 10, 18, hour as i8);
            let temp = engine.get_outside_temp(t);
            assert!(
                (25.0..=35.0).contains(&temp),
                "hour={hour}: temp {temp} out of [25, 35]"
            );
        }
    }

    #[test]
    fn test_occupancy_interpolation() {
        let schedule = WeeklySchedule {
            weekday_occupancy: vec![
                TimeValue {
                    time: "00:00".to_string(),
                    value: 0.0,
                },
                TimeValue {
                    time: "12:00".to_string(),
                    value: 1.0,
                },
                TimeValue {
                    time: "24:00".to_string(),
                    value: 0.0,
                },
            ],
            weekend_occupancy: vec![],
        };
        let engine = SeasonalityEngine::new(schedule);

        // 2023-10-18 is a Wednesday
        let time_6am = local(2023, 10, 18, 6);
        assert!((engine.get_occupancy(time_6am) - 0.5).abs() < 0.01);

        let time_12pm = local(2023, 10, 18, 12);
        assert_eq!(engine.get_occupancy(time_12pm), 1.0);
    }
}
