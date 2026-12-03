use std::fmt;
use std::str::FromStr;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::error::Error;

/// A Kubernetes-style resource quantity, e.g. `"2"`, `"500m"`, `"1Gi"`.
///
/// We keep the original string verbatim instead of normalizing into a
/// numeric type. Kubernetes itself accepts the string form on the wire
/// and normalizes server-side, so storing the lexical form means we
/// don't round-trip through float and lose precision on units like
/// `"1500m"` or `"1.5Gi"`.
///
/// Parsing only validates the *shape* (non-empty, matches the regex
/// `^[0-9]+(\.[0-9]+)?[a-zA-Z]*$`). Numeric range / unit-correctness is
/// the API server's job — we deliberately don't reimplement it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(transparent)]
pub struct ResourceQuantity(String);

impl ResourceQuantity {
    /// Borrow the underlying string.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ResourceQuantity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for ResourceQuantity {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.is_empty() {
            return Err(Error::InvalidQuantity(s.to_owned()));
        }
        // Shape check: digits, optional fractional part, optional unit suffix.
        // Avoids pulling in regex for one validator.
        let mut chars = s.chars().peekable();
        let mut saw_digit = false;
        while let Some(&c) = chars.peek() {
            if c.is_ascii_digit() {
                saw_digit = true;
                chars.next();
            } else {
                break;
            }
        }
        if !saw_digit {
            return Err(Error::InvalidQuantity(s.to_owned()));
        }
        if let Some(&'.') = chars.peek() {
            chars.next();
            let mut saw_frac = false;
            while let Some(&c) = chars.peek() {
                if c.is_ascii_digit() {
                    saw_frac = true;
                    chars.next();
                } else {
                    break;
                }
            }
            if !saw_frac {
                return Err(Error::InvalidQuantity(s.to_owned()));
            }
        }
        // Anything left must be a unit suffix made of ASCII letters.
        for c in chars {
            if !c.is_ascii_alphabetic() {
                return Err(Error::InvalidQuantity(s.to_owned()));
            }
        }
        Ok(Self(s.to_owned()))
    }
}

/// A container resource limit: a quantity (`"8"`, `"24Gi"`), or `none` for no
/// limit at all.
///
/// Like [`ResourceQuantity`] the string is kept verbatim on the wire; parse it
/// with [`FromStr`] to validate, and read it with [`ResourceLimit::quantity`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, JsonSchema)]
#[serde(transparent)]
pub struct ResourceLimit(String);

impl ResourceLimit {
    /// The word that lifts the limit.
    pub const NONE: &'static str = "none";

    /// The limit's quantity, or `None` when it is [`Self::NONE`] (no limit).
    pub fn quantity(&self) -> Option<ResourceQuantity> {
        (!self.0.eq_ignore_ascii_case(Self::NONE)).then(|| ResourceQuantity(self.0.clone()))
    }
}

impl fmt::Display for ResourceLimit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for ResourceLimit {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.eq_ignore_ascii_case(Self::NONE) {
            return Ok(Self(Self::NONE.to_owned()));
        }
        ResourceQuantity::from_str(s).map(|q| Self(q.0))
    }
}

/// Per-sandbox resource budget.
///
/// `cpu` and `memory` are the Pod container's `resources.requests` (what the
/// scheduler reserves) and, by default, also its `resources.limits`.
/// `cpu_limit` / `memory_limit` set a different limit: a larger quantity lets
/// the sandbox burst above what it reserves, and `none` removes the limit (CPU
/// then shares every core on the node). `ephemeral_storage` maps to the Pod's
/// ephemeral-storage limit (the snapshot delta of the sandbox's writable layer).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct ResourceRequests {
    pub cpu: ResourceQuantity,
    pub memory: ResourceQuantity,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub ephemeral_storage: Option<ResourceQuantity>,
    /// CPU limit when it differs from `cpu` (`none`: no limit). Absent: equals `cpu`.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub cpu_limit: Option<ResourceLimit>,
    /// Memory limit when it differs from `memory` (`none`: no limit). Absent: equals `memory`.
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub memory_limit: Option<ResourceLimit>,
}

/// Whether `runtime_class_name` runs the sandbox under gVisor: the cluster
/// default (`None`), `gvisor`, or the `sandbawks-runsc` restore class.
pub fn is_gvisor_runtime_class(runtime_class_name: Option<&str>) -> bool {
    matches!(
        runtime_class_name,
        None | Some("gvisor" | "sandbawks-runsc")
    )
}

/// The numeric value of a Kubernetes quantity (cores for CPU, bytes for
/// memory), or `None` when it isn't one. Follows the Kubernetes grammar: an
/// optional `+`, a decimal number (`1`, `1.5`, `.5`), then a binary-SI suffix
/// (`Ki` … `Ei`), a decimal-SI suffix (`n` … `E`), a decimal exponent (`e9`,
/// `E+3`, `e-2`) or nothing. Only used to compare a limit with its request, so
/// `f64` precision is enough.
fn quantity_value(quantity: &str) -> Option<f64> {
    let s = quantity.strip_prefix('+').unwrap_or(quantity);
    let split = s
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(s.len());
    let (number, suffix) = s.split_at(split);
    if number.matches('.').count() > 1 || !number.bytes().any(|c| c.is_ascii_digit()) {
        return None;
    }
    let number: f64 = number.parse().ok()?;
    let scale = match suffix {
        "" => 1.0,
        "n" => 1e-9,
        "u" => 1e-6,
        "m" => 1e-3,
        "k" => 1e3,
        "M" => 1e6,
        "G" => 1e9,
        "T" => 1e12,
        "P" => 1e15,
        "E" => 1e18,
        "Ki" => 1024.0,
        "Mi" => 1024f64.powi(2),
        "Gi" => 1024f64.powi(3),
        "Ti" => 1024f64.powi(4),
        "Pi" => 1024f64.powi(5),
        "Ei" => 1024f64.powi(6),
        // Decimal exponent: `e` / `E` then a signed integer (a lone `E` is exa, above).
        exponent if exponent.starts_with(['e', 'E']) => {
            let digits = &exponent[1..];
            let unsigned = digits.strip_prefix(['+', '-']).unwrap_or(digits);
            if unsigned.is_empty() || !unsigned.bytes().all(|c| c.is_ascii_digit()) {
                return None;
            }
            10f64.powi(digits.parse().ok()?)
        }
        _ => return None,
    };
    Some(number * scale)
}

/// Why a resource budget's limits can't be applied to a sandbox.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum InvalidResourceLimits {
    /// A value that is neither a Kubernetes quantity nor (for a limit) `none`.
    #[error("{field} {value:?} is not a Kubernetes quantity{or_none}")]
    Malformed {
        /// The offending field.
        field: &'static str,
        /// Its value.
        value: String,
        /// `" or 'none'"` for the limit fields, empty for the requests.
        or_none: &'static str,
    },
    /// A limit lower than its request, which Kubernetes refuses for every Pod.
    #[error("{field} {limit} is lower than the request {request}; Kubernetes rejects a Pod whose limit is below its request")]
    BelowRequest {
        /// The limit field.
        field: &'static str,
        /// The limit.
        limit: String,
        /// The request it is below.
        request: String,
    },
    /// A memory limit that differs from the request outside the one supported
    /// case (a non-gVisor runtime in `Filesystem` persistence).
    #[error("memoryLimit {limit} differs from memory {request}, which is only supported on a non-gVisor runtime class in Filesystem persistence (runtime class {runtime_class}, persistence {persistence}). Memory above the request is best-effort, and a Snapshot restore is scheduled on the request alone. Set memoryLimit equal to memory, or remove it.")]
    MemoryBurstUnsupported {
        /// The memory limit.
        limit: String,
        /// The memory request.
        request: String,
        /// The resolved runtime class (`<default>` when unset).
        runtime_class: String,
        /// The resolved persistence mode.
        persistence: String,
    },
    /// A CPU limit that differs from the request on a gVisor sandbox in
    /// `Snapshot` persistence.
    #[error("cpuLimit {limit} differs from cpu {request}, which is not supported for a gVisor sandbox in Snapshot persistence: gVisor may size the sandbox's vCPUs from its CPU limit, and restoring a checkpoint on a different vCPU count is unverified. Use Filesystem persistence, or set cpuLimit equal to cpu.")]
    CpuBurstOnSnapshot {
        /// The CPU limit.
        limit: String,
        /// The CPU request.
        request: String,
    },
}

impl ResourceRequests {
    /// Check the limits against the requests and against the sandbox's
    /// *resolved* runtime class and persistence mode, before a Pod is created.
    ///
    /// Without `cpuLimit` and `memoryLimit` there is nothing to check.
    ///
    /// - Every value parses (JSON input skips [`FromStr`]).
    /// - No limit is below its request.
    /// - A `memoryLimit` that differs from `memory` needs a non-gVisor runtime
    ///   class and `Filesystem` persistence: memory above the request is
    ///   reclaimable at any time, and a `Snapshot` restore is placed on the
    ///   request alone.
    /// - A `cpuLimit` that differs from `cpu` is refused for a gVisor sandbox in
    ///   `Snapshot` persistence.
    ///
    /// # Errors
    ///
    /// The first [`InvalidResourceLimits`] found.
    pub fn validate_limits(
        &self,
        runtime_class_name: Option<&str>,
        persistence: crate::PersistenceMode,
    ) -> Result<(), InvalidResourceLimits> {
        // No limit field: today's behavior, nothing new to check (and requests in
        // any syntax the CRD accepts keep working untouched).
        if self.cpu_limit.is_none() && self.memory_limit.is_none() {
            return Ok(());
        }
        let request = |field: &'static str, q: &ResourceQuantity| {
            quantity_value(q.as_str()).ok_or_else(|| InvalidResourceLimits::Malformed {
                field,
                value: q.to_string(),
                or_none: "",
            })
        };
        let cpu = request("cpu", &self.cpu)?;
        let memory = request("memory", &self.memory)?;
        // `None`: no limit field; `Some(None)`: `none`; `Some(Some(v))`: a quantity.
        let limit = |field: &'static str,
                     l: &Option<ResourceLimit>|
         -> Result<Option<Option<f64>>, InvalidResourceLimits> {
            let Some(l) = l else { return Ok(None) };
            let malformed = || InvalidResourceLimits::Malformed {
                field,
                value: l.to_string(),
                or_none: " or 'none'",
            };
            match l.quantity() {
                None => Ok(Some(None)),
                Some(q) => quantity_value(q.as_str())
                    .map(|v| Some(Some(v)))
                    .ok_or_else(malformed),
            }
        };
        let cpu_limit = limit("cpuLimit", &self.cpu_limit)?;
        let memory_limit = limit("memoryLimit", &self.memory_limit)?;
        for (field, lim, req, l, r) in [
            ("cpuLimit", cpu_limit, cpu, &self.cpu_limit, &self.cpu),
            (
                "memoryLimit",
                memory_limit,
                memory,
                &self.memory_limit,
                &self.memory,
            ),
        ] {
            if let (Some(Some(v)), Some(l)) = (lim, l) {
                if v < req {
                    return Err(InvalidResourceLimits::BelowRequest {
                        field,
                        limit: l.to_string(),
                        request: r.to_string(),
                    });
                }
            }
        }
        let differs = |lim: Option<Option<f64>>, req: f64| match lim {
            None => false,
            Some(None) => true,
            Some(Some(v)) => v != req,
        };
        let gvisor = is_gvisor_runtime_class(runtime_class_name);
        if differs(memory_limit, memory)
            && (gvisor || persistence != crate::PersistenceMode::Filesystem)
        {
            return Err(InvalidResourceLimits::MemoryBurstUnsupported {
                limit: self
                    .memory_limit
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_default(),
                request: self.memory.to_string(),
                runtime_class: runtime_class_name.unwrap_or("<default>").to_owned(),
                persistence: format!("{persistence:?}"),
            });
        }
        if differs(cpu_limit, cpu) && gvisor && persistence == crate::PersistenceMode::Snapshot {
            return Err(InvalidResourceLimits::CpuBurstOnSnapshot {
                limit: self
                    .cpu_limit
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_default(),
                request: self.cpu.to_string(),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod resource_limit_tests {
    use super::*;

    #[test]
    fn none_lifts_the_limit_and_quantities_parse() {
        let none: ResourceLimit = "none".parse().unwrap();
        assert_eq!(none.quantity(), None);
        let none_upper: ResourceLimit = "None".parse().unwrap();
        assert_eq!(none_upper.quantity(), None);
        let mem: ResourceLimit = "24Gi".parse().unwrap();
        assert_eq!(mem.quantity().unwrap().as_str(), "24Gi");
        assert!("".parse::<ResourceLimit>().is_err());
        assert!("lots".parse::<ResourceLimit>().is_err());
    }

    #[test]
    fn limits_are_optional_on_the_wire() {
        let r: ResourceRequests = serde_json::from_str(r#"{"cpu":"1","memory":"512Mi"}"#).unwrap();
        assert_eq!((r.cpu_limit, r.memory_limit), (None, None));
        let r: ResourceRequests = serde_json::from_str(
            r#"{"cpu":"1","memory":"512Mi","cpuLimit":"none","memoryLimit":"24Gi"}"#,
        )
        .unwrap();
        assert_eq!(r.cpu_limit.unwrap().quantity(), None);
        assert_eq!(r.memory_limit.unwrap().quantity().unwrap().as_str(), "24Gi");
        let plain = ResourceRequests {
            cpu: "1".parse().unwrap(),
            memory: "1Gi".parse().unwrap(),
            ephemeral_storage: None,
            cpu_limit: None,
            memory_limit: None,
        };
        let out = serde_json::to_string(&plain).unwrap();
        assert!(
            !out.contains("Limit"),
            "absent limits stay off the wire: {out}"
        );
    }
}

#[cfg(test)]
mod validate_limits_tests {
    use super::*;
    use crate::PersistenceMode::{Filesystem, Snapshot};

    fn res(
        cpu: &str,
        memory: &str,
        cpu_limit: Option<&str>,
        memory_limit: Option<&str>,
    ) -> ResourceRequests {
        ResourceRequests {
            cpu: ResourceQuantity(cpu.into()),
            memory: ResourceQuantity(memory.into()),
            ephemeral_storage: None,
            cpu_limit: cpu_limit.map(|l| ResourceLimit(l.into())),
            memory_limit: memory_limit.map(|l| ResourceLimit(l.into())),
        }
    }

    #[test]
    fn absent_or_equal_limits_pass_everywhere() {
        for class in [None, Some("gvisor"), Some("nvidia")] {
            for mode in [Snapshot, Filesystem] {
                assert!(res("1", "2Gi", None, None)
                    .validate_limits(class, mode)
                    .is_ok());
                assert!(res("1", "2Gi", Some("1000m"), Some("2048Mi"))
                    .validate_limits(class, mode)
                    .is_ok());
            }
        }
    }

    #[test]
    fn memory_burst_only_on_non_gvisor_filesystem() {
        assert!(res("1", "8Gi", None, Some("24Gi"))
            .validate_limits(Some("nvidia"), Filesystem)
            .is_ok());
        assert!(res("1", "8Gi", None, Some("none"))
            .validate_limits(Some("nvidia"), Filesystem)
            .is_ok());
        for (class, mode) in [
            (None, Filesystem),
            (Some("gvisor"), Filesystem),
            (Some("sandbawks-runsc"), Filesystem),
            (Some("nvidia"), Snapshot),
        ] {
            let err = res("1", "8Gi", None, Some("24Gi"))
                .validate_limits(class, mode)
                .unwrap_err();
            assert!(
                matches!(err, InvalidResourceLimits::MemoryBurstUnsupported { .. }),
                "{class:?} {mode:?}: {err}"
            );
        }
    }

    #[test]
    fn cpu_burst_refused_only_for_gvisor_snapshot() {
        assert!(res("1", "2Gi", Some("none"), None)
            .validate_limits(Some("nvidia"), Snapshot)
            .is_ok());
        assert!(res("1", "2Gi", Some("none"), None)
            .validate_limits(Some("gvisor"), Filesystem)
            .is_ok());
        let err = res("1", "2Gi", Some("4"), None)
            .validate_limits(None, Snapshot)
            .unwrap_err();
        assert!(
            matches!(err, InvalidResourceLimits::CpuBurstOnSnapshot { .. }),
            "{err}"
        );
    }

    #[test]
    fn limit_below_request_and_malformed_values_are_rejected() {
        let err = res("2", "2Gi", Some("500m"), None)
            .validate_limits(Some("nvidia"), Filesystem)
            .unwrap_err();
        assert!(
            matches!(
                err,
                InvalidResourceLimits::BelowRequest {
                    field: "cpuLimit",
                    ..
                }
            ),
            "{err}"
        );
        let err = res("1", "8Gi", None, Some("4Gi"))
            .validate_limits(Some("nvidia"), Filesystem)
            .unwrap_err();
        assert!(
            matches!(
                err,
                InvalidResourceLimits::BelowRequest {
                    field: "memoryLimit",
                    ..
                }
            ),
            "{err}"
        );
        // As if it arrived as JSON, skipping FromStr.
        let err = res("1", "2Gi", Some("lots"), None)
            .validate_limits(Some("nvidia"), Filesystem)
            .unwrap_err();
        assert!(
            matches!(
                err,
                InvalidResourceLimits::Malformed {
                    field: "cpuLimit",
                    ..
                }
            ),
            "{err}"
        );
        // A malformed request only matters once a limit has to be compared with it.
        let err = res("1", "2GB", None, Some("4Gi"))
            .validate_limits(Some("nvidia"), Filesystem)
            .unwrap_err();
        assert!(
            matches!(
                err,
                InvalidResourceLimits::Malformed {
                    field: "memory",
                    ..
                }
            ),
            "{err}"
        );
    }
}

#[cfg(test)]
mod quantity_syntax_tests {
    use super::*;
    use crate::PersistenceMode::{Filesystem, Snapshot};

    #[test]
    fn kubernetes_quantity_forms_parse() {
        for (q, v) in [
            ("1e9", 1e9),
            ("1E+3", 1e3),
            ("5e-1", 0.5),
            ("+2", 2.0),
            (".5", 0.5),
            ("1.5Gi", 1.5 * 1024f64.powi(3)),
            ("500m", 0.5),
            ("2E", 2e18),
        ] {
            assert_eq!(quantity_value(q), Some(v), "{q}");
        }
        for q in ["", "e9", "1e", "1e+", "1.2.3", "-1", "2GB", "1x", "."] {
            assert_eq!(quantity_value(q), None, "{q:?}");
        }
    }

    #[test]
    fn exponent_requests_keep_working_without_limits() {
        // As stored in a CR: the CRD and serde accept any string here.
        let r: ResourceRequests = serde_json::from_str(r#"{"cpu":"1","memory":"1e9"}"#).unwrap();
        for class in [None, Some("gvisor"), Some("nvidia")] {
            for mode in [Snapshot, Filesystem] {
                assert!(r.validate_limits(class, mode).is_ok(), "{class:?} {mode:?}");
            }
        }
        // Even a request no parser here understands passes when no limit is set.
        let odd: ResourceRequests = serde_json::from_str(r#"{"cpu":"1","memory":"1Gb"}"#).unwrap();
        assert!(odd.validate_limits(None, Snapshot).is_ok());
    }

    #[test]
    fn exponent_limits_compare_by_value() {
        let r: ResourceRequests =
            serde_json::from_str(r#"{"cpu":"1","memory":"1e9","memoryLimit":"2e9"}"#).unwrap();
        assert!(r.validate_limits(Some("nvidia"), Filesystem).is_ok());
        let r: ResourceRequests =
            serde_json::from_str(r#"{"cpu":"1","memory":"1e9","memoryLimit":"5e8"}"#).unwrap();
        assert!(matches!(
            r.validate_limits(Some("nvidia"), Filesystem),
            Err(InvalidResourceLimits::BelowRequest { .. })
        ));
        // Equal by value, spelled differently: not a burst, so fine under gVisor too.
        let r: ResourceRequests =
            serde_json::from_str(r#"{"cpu":"1","memory":"1G","memoryLimit":"1e9"}"#).unwrap();
        assert!(r.validate_limits(None, Snapshot).is_ok());
    }
}
