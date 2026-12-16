//! Advisory write metadata. Recovery never parses this block.
use super::envelope::{Envelope, Header, SCHEMA};
use super::error::CodecError;
use sha2::{Digest, Sha256};

pub const SIZE: usize = 112;
const MAGIC: &[u8; 8] = b"LATF010\0";

/// A profile-defined observation, never input to recovery. Rule zero means
/// unavailable; a reader must recognize the rule before using the value.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FooterCount {
    pub rule: u64,
    pub value: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Footer {
    pub revision: u64,
    pub end_offset: u64,
    pub changed_secs: u64,
    pub count: FooterCount,
}

fn fingerprint(identity: &str, profile: &super::Format) -> Result<[u8; 32], CodecError> {
    let tuple = serde_json::to_vec(&(SCHEMA, profile, identity))?;
    let mut hash = Sha256::new();
    hash.update(b"runtime-footer-identity-v10\0");
    hash.update(tuple);
    Ok(hash.finalize().into())
}
fn digest(bytes: &[u8]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"runtime-footer-v10\0");
    hash.update(bytes);
    hash.finalize().into()
}

pub(crate) fn encode(
    image: &Envelope,
    end_offset: u64,
    count: FooterCount,
) -> Result<[u8; SIZE], CodecError> {
    let mut bytes = [0; SIZE];
    bytes[..8].copy_from_slice(MAGIC);
    bytes[8..40].copy_from_slice(&fingerprint(&image.identity, &image.profile)?);
    bytes[40..48].copy_from_slice(&image.revision.to_le_bytes());
    bytes[48..56].copy_from_slice(&end_offset.to_le_bytes());
    bytes[56..64].copy_from_slice(&image.changed_secs.to_le_bytes());
    bytes[64..72].copy_from_slice(&count.rule.to_le_bytes());
    bytes[72..80].copy_from_slice(&count.value.to_le_bytes());
    let checksum = digest(&bytes[..80]);
    bytes[80..].copy_from_slice(&checksum);
    Ok(bytes)
}

/// Unknown or damaged hints never invalidate content. `end_offset` is the
/// observed read position, not a file length looked up through another path.
pub fn decode(bytes: &[u8], header: &Header, end_offset: u64) -> Option<Footer> {
    if bytes.len() != SIZE
        || &bytes[..8] != MAGIC
        || header.schema != SCHEMA
        || bytes[8..40] != fingerprint(&header.identity, &header.profile).ok()?
        || bytes[80..] != digest(&bytes[..80])
    {
        return None;
    }
    let number = |part: &[u8]| Some(u64::from_le_bytes(part.try_into().ok()?));
    let footer = Footer {
        revision: number(&bytes[40..48])?,
        end_offset: number(&bytes[48..56])?,
        changed_secs: number(&bytes[56..64])?,
        count: FooterCount {
            rule: number(&bytes[64..72])?,
            value: number(&bytes[72..80])?,
        },
    };
    (footer.revision >= header.revision && footer.revision != 0 && footer.end_offset == end_offset)
        .then_some(footer)
}
