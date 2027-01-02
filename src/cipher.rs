//! End-to-end encryption between this Mac and one phone. See
//! `PROTOCOL.md`.
use pi_rs_core::{Error, Result};

const PROLOGUE: &[u8] = b"pi-remote-v1";
const PAIRING: &str = "Noise_XXpsk3_25519_ChaChaPoly_SHA256";
const PAIRED: &str = "Noise_KK_25519_ChaChaPoly_SHA256";
const JOIN: &[u8] = b"pi-remote-join-v1";
const NO_SECRET: [u8; 32] = [0; 32];
const FRAME_LIMIT: usize = 65_535;
const CHUNK: usize = 65_000;
const MESSAGE_LIMIT: usize = 8 * 1024 * 1024;

fn failed(_: snow::Error) -> Error {
    // The reason would only help someone who probes the handshake.
    Error::Config("the encrypted connection failed".into())
}

pub(crate) struct Keypair {
    pub private: Vec<u8>,
    pub public: Vec<u8>,
}

pub(crate) fn generate() -> Result<Keypair> {
    let pair = snow::Builder::new(PAIRED.parse().map_err(failed)?)
        .generate_keypair()
        .map_err(failed)?;
    Ok(Keypair {
        private: pair.private,
        public: pair.public,
    })
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Exactly 64 lowercase hexadecimal digits.
pub(crate) fn parse_key(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 || !text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        return None;
    }
    let mut key = [0; 32];
    for (index, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(key)
}

/// The Mac's side of a handshake. The phone always speaks first.
pub(crate) struct Handshake {
    state: Box<snow::HandshakeState>,
    asks: Asks,
}

/// What a phone that this Mac does not know may come for.
#[derive(Clone, Copy, PartialEq)]
enum Asks {
    /// Nothing: it has to be one of the phones that are paired.
    Nothing,
    /// To be let in by a phone that is already paired, without a code.
    OnlyToJoin,
    /// That, or to pair with the secret of a code.
    ToPairOrJoin,
    Joins,
}

/// One step of the handshake: what to send back, and what the phone said.
pub(crate) struct Step {
    pub reply: Option<Vec<u8>>,
    pub payload: Vec<u8>,
}

impl Handshake {
    /// Without a secret, the phone can only ask to join.
    pub fn pairing(private: &[u8], secret: Option<&[u8; 32]>) -> Result<Self> {
        snow::Builder::new(PAIRING.parse().map_err(failed)?)
            .prologue(PROLOGUE)
            .and_then(|builder| builder.local_private_key(private))
            .and_then(|builder| builder.psk(3, secret.unwrap_or(&NO_SECRET)))
            .and_then(snow::Builder::build_responder)
            .map(|state| Self {
                state: Box::new(state),
                asks: match secret {
                    Some(_) => Asks::ToPairOrJoin,
                    None => Asks::OnlyToJoin,
                },
            })
            .map_err(failed)
    }

    pub fn paired(private: &[u8], phone: &[u8; 32]) -> Result<Self> {
        snow::Builder::new(PAIRED.parse().map_err(failed)?)
            .prologue(PROLOGUE)
            .and_then(|builder| builder.local_private_key(private))
            .and_then(|builder| builder.remote_public_key(phone))
            .and_then(snow::Builder::build_responder)
            .map(|state| Self {
                state: Box::new(state),
                asks: Asks::Nothing,
            })
            .map_err(failed)
    }

    pub fn receive(&mut self, frame: &[u8]) -> Result<Step> {
        if frame.len() > FRAME_LIMIT {
            return Err(Error::Config("oversized handshake".into()));
        }
        let mut buffer = vec![0; FRAME_LIMIT];
        let length = self
            .state
            .read_message(frame, &mut buffer)
            .map_err(failed)?;
        let payload = buffer[..length].to_vec();
        if matches!(self.asks, Asks::OnlyToJoin | Asks::ToPairOrJoin)
            && !self.state.is_handshake_finished()
        {
            let said = serde_json::from_slice::<serde_json::Value>(&payload).unwrap_or_default();
            if said["join"] == 1 {
                // No secret vouches for this phone: only the digits of `Join`
                // and the owner do.
                self.state.set_psk(3, &NO_SECRET).map_err(failed)?;
                self.asks = Asks::Joins;
            } else if self.asks == Asks::OnlyToJoin {
                return Err(Error::Config("no code is shown".into()));
            }
        }
        // Older versions say nothing here, so the phone can tell them apart.
        let says: &[u8] = if self.joins() { br#"{"join":1}"# } else { &[] };
        let reply = if self.state.is_handshake_finished() {
            None
        } else {
            let length = self
                .state
                .write_message(says, &mut buffer)
                .map_err(failed)?;
            Some(buffer[..length].to_vec())
        };
        Ok(Step { reply, payload })
    }

    /// Whether the phone came without a code.
    pub fn joins(&self) -> bool {
        self.asks == Asks::Joins
    }

    pub fn hash(&self) -> Vec<u8> {
        self.state.get_handshake_hash().to_vec()
    }

    pub fn finished(&self) -> bool {
        self.state.is_handshake_finished()
    }

    /// Six digits that differ if someone stands between the two devices.
    pub fn code(&self) -> String {
        digits(self.state.get_handshake_hash())
    }

    pub fn phone_key(&self) -> Option<String> {
        self.state.get_remote_static().map(hex)
    }

    pub fn into_channel(self) -> Result<Channel> {
        Ok(Channel {
            state: Box::new(self.state.into_transport_mode().map_err(failed)?),
            partial: Vec::new(),
        })
    }
}

fn digits(hash: &[u8]) -> String {
    let number = u32::from_be_bytes([hash[0], hash[1], hash[2], hash[3]]);
    format!("{:06}", number % 1_000_000)
}

fn sha256(parts: &[&[u8]]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    hash.update(JOIN);
    parts.iter().for_each(|part| hash.update(part));
    hash.finalize().into()
}

/// The digits of a device that came without a code. Someone between the two
/// devices sees two handshakes, and could try keys until both end in the same
/// digits. So the device first commits to a number that it shows only after
/// it has this computer's: by then neither can be chosen any more.
pub(crate) struct Join {
    hash: Vec<u8>,
    committed: [u8; 32],
    own: [u8; 32],
}

impl Join {
    pub fn new(hash: Vec<u8>, committed: [u8; 32], own: [u8; 32]) -> Self {
        Self {
            hash,
            committed,
            own,
        }
    }

    /// The number that the phone may see once it has committed to its own.
    pub fn own(&self) -> String {
        hex(&self.own)
    }

    /// Nothing if this is not the number that the phone had committed to.
    pub fn code(&self, shown: &[u8; 32]) -> Option<String> {
        (sha256(&[shown]) == self.committed)
            .then(|| digits(&sha256(&[&self.hash, shown, &self.own])))
    }
}

pub(crate) struct Channel {
    state: Box<snow::TransportState>,
    partial: Vec<u8>,
}

impl Channel {
    pub fn seal(&mut self, message: &[u8]) -> Result<Vec<Vec<u8>>> {
        if message.len() > MESSAGE_LIMIT {
            return Err(Error::Config("message is too large for the phone".into()));
        }
        let count = message.len().div_ceil(CHUNK).max(1);
        let mut frames = Vec::with_capacity(count);
        for index in 0..count {
            let start = index * CHUNK;
            let chunk = &message[start..message.len().min(start + CHUNK)];
            let mut plain = Vec::with_capacity(chunk.len() + 1);
            plain.push(u8::from(index + 1 < count));
            plain.extend_from_slice(chunk);
            let mut frame = vec![0; plain.len() + 16];
            let length = self
                .state
                .write_message(&plain, &mut frame)
                .map_err(failed)?;
            frame.truncate(length);
            frames.push(frame);
        }
        Ok(frames)
    }

    /// A whole message once its last chunk arrives. Any error ends the
    /// connection.
    pub fn open(&mut self, frame: &[u8]) -> Result<Option<Vec<u8>>> {
        if frame.len() > FRAME_LIMIT {
            return Err(Error::Config("oversized frame".into()));
        }
        let mut plain = vec![0; FRAME_LIMIT];
        let length = self.state.read_message(frame, &mut plain).map_err(failed)?;
        let (flag, chunk) = plain[..length]
            .split_first()
            .ok_or_else(|| Error::Config("empty frame".into()))?;
        if self.partial.len() + chunk.len() > MESSAGE_LIMIT {
            return Err(Error::Config("message is too large".into()));
        }
        self.partial.extend_from_slice(chunk);
        match flag {
            0 => Ok(Some(std::mem::take(&mut self.partial))),
            1 => Ok(None),
            _ => Err(Error::Config("unknown frame".into())),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// The phone's side, which ships in the Tachyon AI app.
    pub fn phone(
        private: &[u8],
        mac: Option<&[u8; 32]>,
        secret: Option<&[u8; 32]>,
    ) -> snow::HandshakeState {
        let name = if secret.is_some() { PAIRING } else { PAIRED };
        let mut builder = snow::Builder::new(name.parse().unwrap())
            .prologue(PROLOGUE)
            .unwrap()
            .local_private_key(private)
            .unwrap();
        if let Some(mac) = mac {
            builder = builder.remote_public_key(mac).unwrap();
        }
        if let Some(secret) = secret {
            builder = builder.psk(3, secret).unwrap();
        }
        builder.build_initiator().unwrap()
    }

    fn write(state: &mut snow::HandshakeState, payload: &[u8]) -> Vec<u8> {
        let mut buffer = vec![0; FRAME_LIMIT];
        let length = state.write_message(payload, &mut buffer).unwrap();
        buffer[..length].to_vec()
    }

    fn read(state: &mut snow::HandshakeState, frame: &[u8]) {
        state
            .read_message(frame, &mut vec![0; FRAME_LIMIT])
            .unwrap();
    }

    pub(crate) fn channel(client: snow::HandshakeState) -> Channel {
        Channel {
            state: Box::new(client.into_transport_mode().unwrap()),
            partial: Vec::new(),
        }
    }

    /// What a phone commits to before it shows this number.
    pub(crate) fn commitment(number: &[u8; 32]) -> String {
        hex(&sha256(&[number]))
    }

    fn connected() -> (Channel, Channel) {
        let (mac, phone_keys) = (generate().unwrap(), generate().unwrap());
        let mut host =
            Handshake::paired(&mac.private, &phone_keys.public.clone().try_into().unwrap())
                .unwrap();
        let mut client = phone(
            &phone_keys.private,
            Some(&mac.public.try_into().unwrap()),
            None,
        );
        let step = host.receive(&write(&mut client, &[])).unwrap();
        read(&mut client, &step.reply.unwrap());
        assert!(host.finished());
        (host.into_channel().unwrap(), channel(client))
    }

    #[test]
    fn pairing_agrees_on_the_code_and_the_keys() {
        let (mac, phone_keys) = (generate().unwrap(), generate().unwrap());
        let secret = [7; 32];
        let mut host = Handshake::pairing(&mac.private, Some(&secret)).unwrap();
        let mut client = phone(&phone_keys.private, None, Some(&secret));
        let step = host.receive(&write(&mut client, &[])).unwrap();
        read(&mut client, &step.reply.unwrap());
        let step = host
            .receive(&write(&mut client, br#"{"label":"iPhone"}"#))
            .unwrap();
        assert!(step.reply.is_none());
        assert_eq!(step.payload, br#"{"label":"iPhone"}"#);
        assert_eq!(host.phone_key(), Some(hex(&phone_keys.public)));
        assert_eq!(client.get_remote_static().unwrap(), mac.public);
        assert_eq!(host.code().len(), 6);
        let hash = client.get_handshake_hash();
        let number = u32::from_be_bytes(hash[..4].try_into().unwrap()) % 1_000_000;
        assert_eq!(host.code(), format!("{number:06}"));
    }

    #[test]
    fn pairing_without_the_secret_from_the_code_fails() {
        let (mac, phone_keys) = (generate().unwrap(), generate().unwrap());
        let mut host = Handshake::pairing(&mac.private, Some(&[7; 32])).unwrap();
        let mut client = phone(&phone_keys.private, None, Some(&[8; 32]));
        let step = host.receive(&write(&mut client, &[])).unwrap();
        read(&mut client, &step.reply.unwrap());
        assert!(host.receive(&write(&mut client, &[])).is_err());
    }

    #[test]
    fn without_a_code_a_phone_can_only_ask_to_join() {
        for secret in [None, Some(&[7; 32])] {
            let (mac, phone_keys) = (generate().unwrap(), generate().unwrap());
            let mut host = Handshake::pairing(&mac.private, secret).unwrap();
            let mut client = phone(&phone_keys.private, None, Some(&NO_SECRET));
            let step = host.receive(&write(&mut client, br#"{"join":1}"#)).unwrap();
            let mut said = vec![0; FRAME_LIMIT];
            let length = client
                .read_message(&step.reply.unwrap(), &mut said)
                .unwrap();
            assert_eq!(&said[..length], br#"{"join":1}"#);
            host.receive(&write(&mut client, &[])).unwrap();
            assert!(host.finished() && host.joins());
            assert_eq!(host.hash(), client.get_handshake_hash());
        }
        // The fixed secret of joining does not pass for that of a code.
        let (mac, phone_keys) = (generate().unwrap(), generate().unwrap());
        let mut host = Handshake::pairing(&mac.private, Some(&[7; 32])).unwrap();
        let mut client = phone(&phone_keys.private, None, Some(&NO_SECRET));
        let step = host.receive(&write(&mut client, &[])).unwrap();
        read(&mut client, &step.reply.unwrap());
        assert!(host.receive(&write(&mut client, &[])).is_err());
        let mut host = Handshake::pairing(&mac.private, None).unwrap();
        let mut client = phone(&phone_keys.private, None, Some(&NO_SECRET));
        assert!(host.receive(&write(&mut client, &[])).is_err());
    }

    #[test]
    fn the_digits_of_a_join_follow_every_part() {
        // The apps check the same example.
        let join = |hash: u8, own: u8| Join::new(vec![hash; 32], sha256(&[&[2; 32]]), [own; 32]);
        let code = join(1, 3).code(&[2; 32]).unwrap();
        assert_eq!(code, "895252");
        assert_ne!(join(4, 3).code(&[2; 32]).unwrap(), code);
        assert_ne!(join(1, 4).code(&[2; 32]).unwrap(), code);
        assert_eq!(join(1, 3).code(&[5; 32]), None, "another number");
    }

    #[test]
    fn a_phone_with_another_key_cannot_connect() {
        let (mac, registered, other) = (
            generate().unwrap(),
            generate().unwrap(),
            generate().unwrap(),
        );
        let mut host =
            Handshake::paired(&mac.private, &registered.public.try_into().unwrap()).unwrap();
        let mut client = phone(&other.private, Some(&mac.public.try_into().unwrap()), None);
        assert!(host.receive(&write(&mut client, &[])).is_err());
    }

    #[test]
    fn messages_survive_chunking_and_reject_replay_reordering_and_changes() {
        let (mut host, mut client) = connected();
        for size in [0, 1, CHUNK, CHUNK + 1, 3 * CHUNK] {
            let message = vec![b'x'; size];
            let frames = client.seal(&message).unwrap();
            assert!(frames.iter().all(|frame| frame.len() <= FRAME_LIMIT));
            let mut received = None;
            for frame in &frames {
                received = host.open(frame).unwrap();
            }
            assert_eq!(received, Some(message));
        }
        let first = client.seal(b"one").unwrap().remove(0);
        assert!(host.open(&first).unwrap().is_some());
        assert!(host.open(&first).is_err(), "replay");
        let (mut host, mut client) = connected();
        let _skipped = client.seal(b"one").unwrap();
        assert!(
            host.open(&client.seal(b"two").unwrap()[0]).is_err(),
            "reordering"
        );
        let (mut host, mut client) = connected();
        let mut frame = client.seal(b"one").unwrap().remove(0);
        frame[0] ^= 1;
        assert!(host.open(&frame).is_err(), "change");
    }

    #[test]
    fn a_message_cannot_grow_past_its_limit() {
        let (mut host, mut client) = connected();
        assert!(client.seal(&vec![0; MESSAGE_LIMIT + 1]).is_err());
        let mut plain = vec![1; CHUNK + 1];
        plain[0] = 1;
        let mut failed = false;
        for _ in 0..=MESSAGE_LIMIT / CHUNK + 1 {
            let mut frame = vec![0; plain.len() + 16];
            let length = client.state.write_message(&plain, &mut frame).unwrap();
            if host.open(&frame[..length]).is_err() {
                failed = true;
                break;
            }
        }
        assert!(failed);
    }

    #[test]
    fn keys_are_strict_hexadecimal() {
        assert!(parse_key(&"a".repeat(64)).is_some());
        for bad in ["", "a", &"A".repeat(64), &"g".repeat(64), &"é".repeat(32)] {
            assert!(parse_key(bad).is_none());
        }
    }
}
