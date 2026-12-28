//! Shared helpers for V2 node integration tests.

/// Choose a block of unprivileged loopback test ports disjoint from Linux's
/// configured ephemeral range. Falls back to the historical 20000..32000 block
/// on other platforms or when `/proc` is unavailable.
pub fn test_loopback_port_range() -> (u16, u16) {
    const PREFERRED_LOW: u16 = 20_000;
    const PREFERRED_HIGH: u16 = 31_999;
    let preferred = (PREFERRED_LOW, PREFERRED_HIGH);
    #[cfg(target_os = "linux")]
    if let Ok(text) = std::fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range") {
        let mut fields = text.split_whitespace();
        if let (Some(low), Some(high)) = (
            fields.next().and_then(|value| value.parse::<u16>().ok()),
            fields.next().and_then(|value| value.parse::<u16>().ok()),
        ) {
            if low <= high {
                if high < PREFERRED_LOW || low > PREFERRED_HIGH {
                    return preferred;
                }
                if low > PREFERRED_LOW {
                    return (PREFERRED_LOW, low - 1);
                }
                if high < PREFERRED_HIGH {
                    return (high + 1, PREFERRED_HIGH);
                }
                // The preferred block lies inside the ephemeral range: move to
                // a block below it when possible, otherwise above it.
                if low > 10_000 {
                    return (10_000, low - 1);
                }
                if high < 65_535 {
                    return (high + 1, 65_535);
                }
            }
        }
    }
    preferred
}
