use std::fmt::Debug;

pub struct Bytes<T>(pub T);

impl Debug for Bytes<u64> {
    #[expect(non_upper_case_globals)]
    fn fmt(&self, fmt: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        const KiB: u64 = 1024;
        const MiB: u64 = 1024 * KiB;
        const GiB: u64 = 1024 * MiB;
        const TiB: u64 = 1024 * GiB;
        const PiB: u64 = 1024 * TiB;
        const EiB: u64 = 1024 * PiB;

        if self.0 < 1000 {
            write!(fmt, "{} B", self.0)
        } else if self.0 < 10 * KiB {
            write!(fmt, "{:.2} KiB", self.0 as f64 / KiB as f64)
        } else if self.0 < 100 * KiB {
            write!(fmt, "{:.1} KiB", self.0 as f64 / KiB as f64)
        } else if self.0 < 1000 * KiB {
            write!(fmt, "{:.0} KiB", self.0 as f64 / KiB as f64)
        } else if self.0 < 10 * MiB {
            write!(fmt, "{:.2} MiB", self.0 as f64 / MiB as f64)
        } else if self.0 < 100 * MiB {
            write!(fmt, "{:.1} MiB", self.0 as f64 / MiB as f64)
        } else if self.0 < 1000 * MiB {
            write!(fmt, "{:.0} MiB", self.0 as f64 / MiB as f64)
        } else if self.0 < 10 * GiB {
            write!(fmt, "{:.2} GiB", self.0 as f64 / GiB as f64)
        } else if self.0 < 100 * GiB {
            write!(fmt, "{:.1} GiB", self.0 as f64 / GiB as f64)
        } else if self.0 < 1_000 * GiB {
            write!(fmt, "{:.0} GiB", self.0 as f64 / GiB as f64)
        } else if self.0 < 10 * TiB {
            write!(fmt, "{:.2} TiB", self.0 as f64 / TiB as f64)
        } else if self.0 < 100 * TiB {
            write!(fmt, "{:.1} TiB", self.0 as f64 / TiB as f64)
        } else if self.0 < 1_000 * TiB {
            write!(fmt, "{:.0} TiB", self.0 as f64 / TiB as f64)
        } else if self.0 < 10 * PiB {
            write!(fmt, "{:.2} PiB", self.0 as f64 / PiB as f64)
        } else if self.0 < 100 * PiB {
            write!(fmt, "{:.1} PiB", self.0 as f64 / PiB as f64)
        } else if self.0 < 1_000 * PiB {
            write!(fmt, "{:.0} PiB", self.0 as f64 / PiB as f64)
        } else if self.0 < 10 * EiB {
            write!(fmt, "{:.2} EiB", self.0 as f64 / EiB as f64)
        } else {
            write!(fmt, "{:.1} EiB", self.0 as f64 / EiB as f64)
        }
    }
}

impl Debug for Bytes<i64> {
    fn fmt(&self, fmt: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        if self.0 >= 0 {
            Bytes(self.0 as u64).fmt(fmt)
        } else {
            fmt.write_str("-")?;
            Bytes(self.0.unsigned_abs()).fmt(fmt)
        }
    }
}

impl Debug for Bytes<usize> {
    fn fmt(&self, fmt: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        Bytes(self.0 as u64).fmt(fmt)
    }
}

impl Debug for Bytes<isize> {
    fn fmt(&self, fmt: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        Bytes(self.0 as i64).fmt(fmt)
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn test_bytes_formatting() {
        assert_eq!(format!("{:?}", Bytes(0_u64)), "0 B");
        assert_eq!(format!("{:?}", Bytes(1_u64)), "1 B");
        assert_eq!(format!("{:?}", Bytes(10_u64)), "10 B");
        assert_eq!(format!("{:?}", Bytes(100_u64)), "100 B");
        assert_eq!(format!("{:?}", Bytes(1024_u64)), "1.00 KiB");
        assert_eq!(format!("{:?}", Bytes(1024_u64 * 10)), "10.0 KiB");
        assert_eq!(format!("{:?}", Bytes(1024_u64 * 100)), "100 KiB");
        assert_eq!(format!("{:?}", Bytes(1024_u64 * 1024)), "1.00 MiB");
        assert_eq!(format!("{:?}", Bytes(1024_u64 * 1024 * 10)), "10.0 MiB");
        assert_eq!(format!("{:?}", Bytes(1024_u64 * 1024 * 100)), "100 MiB");
        assert_eq!(format!("{:?}", Bytes(1024_u64 * 1024 * 1024)), "1.00 GiB");
        assert_eq!(
            format!("{:?}", Bytes(1024_u64 * 1024 * 1024 * 10)),
            "10.0 GiB"
        );
        assert_eq!(
            format!("{:?}", Bytes(1024_u64 * 1024 * 1024 * 100)),
            "100 GiB"
        );
        assert_eq!(
            format!("{:?}", Bytes(1024_u64 * 1024 * 1024 * 1024)),
            "1.00 TiB"
        );
        assert_eq!(
            format!("{:?}", Bytes(1024_u64 * 1024 * 1024 * 1024 * 10)),
            "10.0 TiB"
        );
        assert_eq!(
            format!("{:?}", Bytes(1024_u64 * 1024 * 1024 * 1024 * 100)),
            "100 TiB"
        );
        assert_eq!(
            format!("{:?}", Bytes(1024_u64 * 1024 * 1024 * 1024 * 1024)),
            "1.00 PiB"
        );
        assert_eq!(
            format!("{:?}", Bytes(1024_u64 * 1024 * 1024 * 1024 * 1024 * 10)),
            "10.0 PiB"
        );
        assert_eq!(
            format!("{:?}", Bytes(1024_u64 * 1024 * 1024 * 1024 * 1024 * 100)),
            "100 PiB"
        );
        assert_eq!(
            format!("{:?}", Bytes(1024_u64 * 1024 * 1024 * 1024 * 1024 * 1024)),
            "1.00 EiB"
        );
        assert_eq!(
            format!(
                "{:?}",
                Bytes(1024_u64 * 1024 * 1024 * 1024 * 1024 * 1024 * 10)
            ),
            "10.0 EiB"
        );
        assert_eq!(format!("{:?}", Bytes(u64::MAX)), "16.0 EiB");

        assert_eq!(format!("{:?}", Bytes(1000_u64)), "0.98 KiB");
        assert_eq!(format!("{:?}", Bytes(1024_u64 * 1000)), "0.98 MiB");
        assert_eq!(format!("{:?}", Bytes(1024_u64 * 1024 * 1000)), "0.98 GiB");
        assert_eq!(
            format!("{:?}", Bytes(1024_u64 * 1024 * 1024 * 1000)),
            "0.98 TiB"
        );
        assert_eq!(
            format!("{:?}", Bytes(1024_u64 * 1024 * 1024 * 1024 * 1000)),
            "0.98 PiB"
        );
        assert_eq!(
            format!("{:?}", Bytes(1024_u64 * 1024 * 1024 * 1024 * 1024 * 1000)),
            "0.98 EiB"
        );

        assert_eq!(format!("{:?}", Bytes(1_000_000_u64)), "977 KiB");
        assert_eq!(format!("{:?}", Bytes(1_000_000_000_u64)), "954 MiB");
        assert_eq!(format!("{:?}", Bytes(1_000_000_000_000_u64)), "931 GiB");
        assert_eq!(format!("{:?}", Bytes(1_000_000_000_000_000_u64)), "909 TiB");
        assert_eq!(
            format!("{:?}", Bytes(1_000_000_000_000_000_000_u64)),
            "888 PiB"
        );
    }
}
