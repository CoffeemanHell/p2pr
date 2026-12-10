const RMEM_WANTED: u64 = 7_340_032;

pub fn rmem_hint() -> Option<&'static str> {
    let v: u64 = std::fs::read_to_string("/proc/sys/net/core/rmem_max")
        .ok()?
        .trim()
        .parse()
        .ok()?;
    (v < RMEM_WANTED).then_some(
        "Hız sınırlı olabilir: sudo sysctl -w net.core.rmem_max=7340032 net.core.wmem_max=7340032",
    )
}
