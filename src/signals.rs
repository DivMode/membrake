//! What the kernel runs out of, read straight from sysctl and statfs.
//!
//! Nothing here spawns a process or allocates, so the sampling loop is safe to run once a
//! second on a machine that is short of memory.

use std::ffi::CStr;
use std::fmt;
use std::mem::MaybeUninit;
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

/// The kernel declares the compressor exhausted at 98% of either limit.
pub const KERNEL_LIMIT: f64 = 0.98;

/// The volume that holds the swap files.
const SWAP_VOLUME: &CStr = c"/System/Volumes/VM";

/// `kern.memorystatus_vm_pressure_level`. It ignores swap and can read normal while the
/// machine thrashes, so the engine uses it only as a backstop.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Pressure {
    Normal = 1,
    Warn = 2,
    Critical = 4,
}

impl Pressure {
    pub fn from_raw(raw: u64) -> Pressure {
        match raw {
            4.. => Pressure::Critical,
            2..=3 => Pressure::Warn,
            _ => Pressure::Normal,
        }
    }
}

/// Physical and compressed anonymous memory from `host_statistics64(HOST_VM_INFO64)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VmMemory {
    /// Non-pageable kernel and wired memory (`wire_count`).
    pub wired: u64,
    /// Uncompressed non-purgeable anonymous memory (`internal_page_count - purgeable_count`).
    pub internal: u64,
    /// File-backed cache pages (`external_page_count`).
    pub external: u64,
    /// Physical RAM occupied by the in-memory compressor (`compressor_page_count`).
    pub comp_occ: u64,
    /// Uncompressed size of pages currently held in the in-memory compressor (excludes swap).
    pub comp_uncomp: u64,
    /// Uncompressed size of compressed pages currently stored in swap (`swapped_count`).
    pub comp_swapped: u64,
}

/// One raw reading. Pressure decisions belong to the engine.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Signals {
    /// Engine time: seconds of awake uptime (`CLOCK_UPTIME_RAW`). It never steps and does not
    /// advance while the Mac sleeps, so deadlines and the maximum freeze time
    /// count only time the machine was running.
    pub time: f64,
    /// Seconds since the Unix epoch, for log lines and the recorder only.
    pub wall: f64,
    /// Compressor segments in use over the segment limit, 0..1.
    pub segments: f64,
    /// Compressed pages over the compressed-page limit, 0..1.
    pub pages: f64,
    pub swap_used: u64,
    /// Room left for swap: free bytes on the swap volume plus unused swapfile space.
    pub headroom: u64,
    pub ram: u64,
    /// `kern.memorystatus_level`: percent of memory the kernel counts as available.
    pub level: i32,
    pub pressure: Pressure,
    /// VM page breakdown for real-memory queue admission; `None` in legacy recordings.
    pub vm: Option<VmMemory>,
}

impl Signals {
    /// Distance to the cliff: whichever compressor limit is closer.
    pub fn occupancy(&self) -> f64 {
        self.segments.max(self.pages)
    }
}

#[derive(Debug)]
pub struct ReadError {
    pub what: &'static str,
    pub source: std::io::Error,
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.what, self.source)
    }
}

impl std::error::Error for ReadError {}

/// Wall-clock seconds since the Unix epoch. Only for timestamps; it can step.
pub fn wall() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

/// Seconds of awake uptime: monotonic, and stopped while the machine sleeps.
pub fn uptime() -> f64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a valid timespec.
    unsafe { libc::clock_gettime(libc::CLOCK_UPTIME_RAW, &mut ts) };
    ts.tv_sec as f64 + ts.tv_nsec as f64 * 1e-9
}

/// Reads a 4- or 8-byte integer sysctl. A 4-byte value lands in the low half of the zeroed
/// buffer on a little-endian machine, which is every Mac this runs on.
fn sysctl_u64(name: &'static CStr) -> Result<u64, ReadError> {
    let mut value: u64 = 0;
    let mut len = size_of::<u64>();
    // SAFETY: `value` is a valid 8-byte buffer and `len` says so.
    let rc = unsafe {
        libc::sysctlbyname(
            name.as_ptr(),
            (&raw mut value).cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if rc != 0 {
        return Err(ReadError {
            what: name.to_str().unwrap_or("sysctl"),
            source: std::io::Error::last_os_error(),
        });
    }
    Ok(value)
}

fn ratio(used: &'static CStr, limit: &'static CStr) -> Result<f64, ReadError> {
    let limit = sysctl_u64(limit)?;
    Ok(if limit == 0 {
        0.0
    } else {
        sysctl_u64(used)? as f64 / limit as f64
    })
}

fn swap_usage() -> Result<libc::xsw_usage, ReadError> {
    let mut usage = MaybeUninit::<libc::xsw_usage>::zeroed();
    let mut len = size_of::<libc::xsw_usage>();
    // SAFETY: the buffer is a zeroed `xsw_usage` of exactly `len` bytes.
    let rc = unsafe {
        libc::sysctlbyname(
            c"vm.swapusage".as_ptr(),
            usage.as_mut_ptr().cast(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if rc != 0 {
        return Err(ReadError {
            what: "vm.swapusage",
            source: std::io::Error::last_os_error(),
        });
    }
    // SAFETY: the kernel filled it, and zero is a valid bit pattern for every field.
    Ok(unsafe { usage.assume_init() })
}

fn free_bytes(path: &CStr) -> Result<u64, ReadError> {
    let mut st = MaybeUninit::<libc::statfs>::zeroed();
    // SAFETY: `path` is NUL-terminated and `st` is a valid `statfs` buffer.
    if unsafe { libc::statfs(path.as_ptr(), st.as_mut_ptr()) } != 0 {
        return Err(ReadError {
            what: "statfs of the swap volume",
            source: std::io::Error::last_os_error(),
        });
    }
    // SAFETY: statfs succeeded.
    let st = unsafe { st.assume_init() };
    Ok(st.f_bavail * u64::from(st.f_bsize))
}

const HOST_VM_INFO64: libc::c_int = 4;
const HOST_VM_INFO64_REV1_COUNT: u32 = 38;
const HOST_VM_INFO64_REV2_COUNT: u32 = 40;

#[repr(C)]
#[derive(Default)]
struct VmStatistics64 {
    free_count: u32,
    active_count: u32,
    inactive_count: u32,
    wire_count: u32,
    zero_fill_count: u64,
    reactivations: u64,
    pageins: u64,
    pageouts: u64,
    faults: u64,
    cow_faults: u64,
    lookups: u64,
    hits: u64,
    purges: u64,
    purgeable_count: u32,
    speculative_count: u32,
    decompressions: u64,
    compressions: u64,
    swapins: u64,
    swapouts: u64,
    compressor_page_count: u32,
    throttled_count: u32,
    external_page_count: u32,
    internal_page_count: u32,
    total_uncompressed_pages_in_compressor: u64,
    swapped_count: u64,
}

const _: () = assert!(
    size_of::<VmStatistics64>() == HOST_VM_INFO64_REV2_COUNT as usize * size_of::<libc::c_int>()
);

unsafe extern "C" {
    fn mach_host_self() -> u32;
    fn host_statistics64(
        host_priv: u32,
        flavor: libc::c_int,
        host_info_out: *mut libc::c_int,
        host_info_out_cnt: *mut u32,
    ) -> libc::c_int;
}

fn page_size() -> Result<u64, ReadError> {
    static PAGE_SIZE: OnceLock<u64> = OnceLock::new();
    if let Some(&size) = PAGE_SIZE.get() {
        return Ok(size);
    }
    let size = sysctl_u64(c"vm.pagesize")?;
    if size == 0 {
        return Err(ReadError {
            what: "vm.pagesize",
            source: std::io::Error::other("zero page size"),
        });
    }
    let _ = PAGE_SIZE.set(size);
    Ok(size)
}

fn vm_memory(swap_used: u64) -> Result<VmMemory, ReadError> {
    // Cache the host send right once so 1 Hz polling never leaks Mach port user references.
    static HOST: OnceLock<u32> = OnceLock::new();
    let host = *HOST.get_or_init(|| {
        // SAFETY: `mach_host_self` has no preconditions.
        unsafe { mach_host_self() }
    });
    let page = page_size()?;
    let mut vm = VmStatistics64::default();
    let mut count = HOST_VM_INFO64_REV2_COUNT;
    // SAFETY: `vm` has the exact layout and `integer_t` count of `vm_statistics64` rev2.
    let rc = unsafe { host_statistics64(host, HOST_VM_INFO64, (&raw mut vm).cast(), &mut count) };
    if rc != 0 {
        return Err(ReadError {
            what: "host_statistics64(HOST_VM_INFO64)",
            source: std::io::Error::other(format!("kern_return_t {rc}")),
        });
    }
    if count < HOST_VM_INFO64_REV1_COUNT {
        return Err(ReadError {
            what: "host_statistics64(HOST_VM_INFO64)",
            source: std::io::Error::other(format!("short count {count}")),
        });
    }
    let bytes = |pages: u64| pages.saturating_mul(page);
    let swapped = (count >= HOST_VM_INFO64_REV2_COUNT).then_some(bytes(vm.swapped_count));
    // Prefer `vm.compressor.pages_compressed_incore` so in-RAM uncompressed pages are never
    // inflated by swapped segments (on XNU revisions where `total_uncompressed_pages_in_compressor`
    // includes swap) and never double-subtracted (on XNU revisions where it already tracks in-core).
    let (comp_uncomp, comp_swapped) =
        if let Ok(incore) = sysctl_u64(c"vm.compressor.pages_compressed_incore") {
            (bytes(incore), swapped.unwrap_or(0))
        } else if let Some(swapped) = swapped {
            let total = bytes(vm.total_uncompressed_pages_in_compressor);
            (total.saturating_sub(swapped), swapped)
        } else if swap_used > 0 {
            // REV1-only kernel with active swap: keep full total in `used()` via `comp_swapped`
            // while withholding `comp_uncomp` so the ceiling falls back to the default ratio.
            (0, bytes(vm.total_uncompressed_pages_in_compressor))
        } else {
            (bytes(vm.total_uncompressed_pages_in_compressor), 0)
        };
    Ok(VmMemory {
        wired: bytes(u64::from(vm.wire_count)),
        internal: bytes(u64::from(
            vm.internal_page_count.saturating_sub(vm.purgeable_count),
        )),
        external: bytes(u64::from(vm.external_page_count)),
        comp_occ: bytes(u64::from(vm.compressor_page_count)),
        comp_uncomp,
        comp_swapped,
    })
}

/// Takes one reading. Fails, naming the call, if the kernel refuses any of them.
pub fn read() -> Result<Signals, ReadError> {
    let swap = swap_usage()?;
    let vm = vm_memory(swap.xsu_used)?;
    Ok(Signals {
        time: uptime(),
        wall: wall(),
        segments: ratio(
            c"vm.compressor.segment.total",
            c"vm.compressor.segment.limit",
        )?,
        pages: ratio(
            c"vm.compressor.pages_compressed",
            c"vm.compressor.pages_compressed_limit",
        )?,
        swap_used: swap.xsu_used,
        headroom: free_bytes(SWAP_VOLUME)? + swap.xsu_avail,
        ram: sysctl_u64(c"hw.memsize")?,
        level: i32::try_from(sysctl_u64(c"kern.memorystatus_level")? & 0xFFFF_FFFF).unwrap_or(0),
        pressure: Pressure::from_raw(sysctl_u64(c"kern.memorystatus_vm_pressure_level")?),
        vm: Some(vm),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Catches a wrong sysctl name or width: every value must come back plausible on the
    /// machine running the tests.
    #[test]
    fn live_reading_is_plausible() {
        let s = read().expect("all signal sysctls exist on macOS");
        assert!(s.ram >= 1 << 30, "ram {}", s.ram);
        assert!(
            (0.0..=1.0).contains(&s.occupancy()),
            "occupancy {}",
            s.occupancy()
        );
        assert!((0..=100).contains(&s.level), "level {}", s.level);
        assert!(s.headroom > 0);
        assert!(s.wall > 1.7e9);
        assert!(s.time > 0.0 && s.time < s.wall);
        let vm = s.vm.expect("live reading populates VM memory statistics");
        assert!(vm.wired > 0 && vm.wired < s.ram, "wired {}", vm.wired);
        assert!(
            vm.internal > 0 && vm.internal < s.ram,
            "internal {}",
            vm.internal
        );
        assert!(vm.external < s.ram, "external {}", vm.external);
        assert!(vm.comp_occ < s.ram, "comp_occ {}", vm.comp_occ);
    }
}
